"""Projected CQ bounds using the unmodified, checked-out LpBound LP helpers.

``atoms`` maps unique relation-occurrence aliases to their logical variables.
``statistics[(alias, variable)]`` is the upstream sequence
``[L0, L1, ..., Lmax_p, Linfinity]`` for that conditioning variable.  Norms and
projection caps must be certified upper bounds on set-valued relations.  The
caller must include only atoms actually enforced by the intermediate query.

For an ordinary bound, maximize H(head).  With ``conditioning=U`` and
``coefficient=1-1/p`` the objective is H(head)-(1-1/p)H(U), whose exponential
bounds the Lp norm of the projected query's degree sequence.  coefficient=1
gives its maximum degree.  This module does not collect statistics or run SQL.

The upstream generic solver adds one synthetic payload variable per relation.
For set-valued CQs whose full schemas are known here, payload is a deterministic
function of the atom tuple.  Its joint entropy can therefore be mapped directly
to H(atom variables), avoiding those additional variables without weakening the
degree constraints.  Upstream source files are never modified.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from functools import lru_cache
import hashlib
import importlib
from itertools import combinations
import math
import os
from pathlib import Path
import sys
from threading import RLock
from typing import Any


DEFAULT_LPBOUND_SOURCE = Path("/data/wcoj_by_sql/LpBound/src")
DEFAULT_DEPENDENCIES = Path(
    "/data/wcoj_by_sql/experiments/c4_official_lpbound_20261124/.venv/lib"
)


@dataclass(frozen=True)
class EntropyConstraint:
    """Certified H(variables)-coefficient*H(conditioning) <= log2_bound."""

    variables: tuple[str, ...]
    conditioning: tuple[str, ...] = ()
    coefficient: float = 0.0
    log2_bound: float = 0.0
    label: str = "derived"


@dataclass(frozen=True)
class BoundResult:
    cardinality: float
    log2_bound: float
    status: str
    active_constraints: tuple[tuple[str, float], ...]
    head: tuple[str, ...]
    conditioning: tuple[str, ...]
    coefficient: float
    source_files: tuple[tuple[str, str], ...]
    raw_log2_bound: float = 0.0
    dual_log2_bound: float = 0.0
    dual_residual_repair: float = 0.0
    numerical_guard: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _variables(values: Sequence[str], label: str) -> tuple[str, ...]:
    result = tuple(sorted(set(values)))
    if any(not isinstance(value, str) or not value for value in result):
        raise ValueError(f"{label} must contain nonempty variable names")
    return result


def _positive_norm(value: float, label: str) -> float:
    value = float(value)
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{label} must be finite and nonnegative")
    if 0 < value < 1:
        raise ValueError(f"{label} is below one for a nonempty set relation")
    return value


@lru_cache(maxsize=4)
def _dependencies(source: str) -> tuple[Any, Any, Any, Any, tuple[tuple[str, str], ...]]:
    source_path = Path(source).resolve()
    if not (source_path / "lpbound/solver/statistics_inequalities.py").is_file():
        raise FileNotFoundError(f"LpBound source not found at {source_path}")
    try:
        pywraplp = importlib.import_module("ortools.linear_solver.pywraplp")
    except ModuleNotFoundError as error:
        if not (error.name or "").startswith("ortools"):
            raise
        configured = os.environ.get("LPBOUND_DEPENDENCY_PATH")
        candidates = (
            [Path(configured)] if configured else
            sorted(DEFAULT_DEPENDENCIES.glob("python*/site-packages"))
        )
        for candidate in candidates:
            if (candidate / "ortools").is_dir() and str(candidate) not in sys.path:
                sys.path.append(str(candidate))
        try:
            pywraplp = importlib.import_module("ortools.linear_solver.pywraplp")
        except ModuleNotFoundError as nested:
            raise RuntimeError(
                "OR-Tools is required. Use the existing official LpBound venv, "
                "or set LPBOUND_DEPENDENCY_PATH to its site-packages directory."
            ) from nested
    if str(source_path) not in sys.path:
        sys.path.insert(0, str(source_path))
    statistics = importlib.import_module("lpbound.solver.statistics_inequalities")
    shannon = importlib.import_module("lpbound.solver.basic_shannon_inequalities")
    utils = importlib.import_module("lpbound.solver.solver_utils")
    paths = (Path(statistics.__file__).resolve(), Path(shannon.__file__).resolve(),
             Path(utils.__file__).resolve())
    if any(not path.is_relative_to(source_path) for path in paths):
        raise RuntimeError("An imported lpbound package comes from a different checkout")
    provenance = tuple((str(path), hashlib.sha256(path.read_bytes()).hexdigest()) for path in paths)
    return pywraplp, statistics, shannon, utils, provenance


class BoundOracle:
    """One reusable official LpBound model, with projected-objective caching.

    This is an exponential LP and is intentionally limited to small CQs.  It
    contains all logical-variable entropy subsets, plus valid norm constraints;
    no optimizer cardinality estimates are interpreted as upper bounds.
    """

    def __init__(
        self,
        atoms: Mapping[str, Sequence[str]],
        statistics: Mapping[tuple[str, str], Sequence[float]],
        projection_caps: Mapping[tuple[str, ...], float] | None = None,
        extra_constraints: Sequence[EntropyConstraint] = (),
        *,
        lpbound_path: str | Path | None = None,
        max_variables: int = 9,
    ) -> None:
        self.atoms = {alias: _variables(variables, f"atom {alias}")
                      for alias, variables in sorted(atoms.items())}
        if not self.atoms or any(not isinstance(alias, str) or not alias for alias in self.atoms):
            raise ValueError("atoms must map nonempty occurrence aliases to variable sequences")
        if any(not variables for variables in self.atoms.values()):
            raise ValueError("zero-arity atoms are not supported")
        self.variables = tuple(sorted({v for vs in self.atoms.values() for v in vs}))
        if len(self.variables) > max_variables:
            raise ValueError(f"LP has {len(self.variables)} variables, exceeding limit {max_variables}")
        source = Path(lpbound_path or os.environ.get("LPBOUND_SOURCE", DEFAULT_LPBOUND_SOURCE))
        self.pywraplp, official_stats, shannon, utils, self.source_files = _dependencies(str(source))
        self.solver = self.pywraplp.Solver.CreateSolver("GLOP")
        if self.solver is None:
            raise RuntimeError("OR-Tools GLOP solver is unavailable")
        self._entropy = utils.entropy
        self._ids = {variable: str(index + 1) for index, variable in enumerate(self.variables)}
        self._zero = self.solver.NumVar(0, 0, "H_empty")
        self._h: dict[tuple[str, ...], Any] = {(): self._zero}
        lp_variables: dict[str, Any] = {"": self._zero}
        subsets: list[list[str]] = []
        for size in range(1, len(self.variables) + 1):
            for variables in combinations(self.variables, size):
                ids = [self._ids[variable] for variable in variables]
                name = utils.entropy(ids)
                variable = self.solver.NumVar(0, self.solver.infinity(), f"H_{name}")
                self._h[variables] = variable
                lp_variables[name] = variable
                subsets.append(ids)
        shannon.add_basic_shannon_monotonicity_inequalities(self.solver, lp_variables, subsets)
        shannon.add_basic_shannon_submodularity_inequalities(self.solver, lp_variables, subsets)
        # The upstream monotonicity helper omits size-two to size-one cases.
        for pair in combinations(self.variables, 2):
            for singleton in pair:
                self.solver.Add(self._h[pair] >= self._h[(singleton,)],
                                f"Pair monotonicity: H{pair} >= H({singleton})")

        self.empty = False
        # These are certified entropy caps used to repair a floating-point
        # dual solution. A cap on H(V) also caps every subset of V.
        self._caps: dict[tuple[str, ...], float] = {(): 0.0}
        normalized_stats: dict[tuple[str, str], tuple[float, ...]] = {}
        join_pool_map: dict[tuple[str, str], int] = {}
        join_pool_alias_map: dict[str, list[int]] = {}
        for index, (alias, variables) in enumerate(self.atoms.items()):
            # Internal aliases avoid any collision with upstream entropy names.
            internal_alias = f"r{index}"
            ids = [int(self._ids[variable]) for variable in variables]
            join_pool_alias_map[internal_alias] = ids
            star = utils.entropy([str(value) for value in ids] + [f"0{internal_alias}"])
            lp_variables[star] = self._h[variables]
        aliases = {alias: f"r{index}" for index, alias in enumerate(self.atoms)}
        for key, values in sorted(statistics.items()):
            alias, conditioning = key
            if alias not in self.atoms or conditioning not in self.atoms[alias]:
                raise ValueError(f"statistics key {key!r} is not an atom conditioning variable")
            norms = tuple(_positive_norm(value, f"statistics {key}") for value in values)
            if len(norms) < 3:
                raise ValueError("norm sequences require L0, L1, and a final Linfinity entry")
            if any(norm == 0 for norm in norms):
                self.empty = True
                continue
            internal_alias = aliases[alias]
            normalized_stats[(internal_alias, conditioning)] = norms
            join_pool_map[(internal_alias, conditioning)] = int(self._ids[conditioning])
            # Upstream ignores L0, but the supplied support size is a valid cap.
            self.solver.Add(self._h[(conditioning,)] <= math.log2(norms[0]),
                            f"L0 domain: {alias}.{conditioning} <= {norms[0]}")
            self._add_cap((conditioning,), math.log2(norms[0]))
            self._add_cap(self.atoms[alias], math.log2(norms[1]))
        official_stats.add_statistics_inequalities(
            self.solver, lp_variables, normalized_stats, join_pool_map, join_pool_alias_map,
        )
        for variables, cap in sorted((projection_caps or {}).items()):
            variables = self._check_variables(variables, "projection cap")
            cap = _positive_norm(cap, "projection cap")
            if cap == 0:
                self.empty = True
            else:
                self.solver.Add(self._h[variables] <= math.log2(cap),
                                f"Projection cap: {variables} <= {cap}")
                self._add_cap(variables, math.log2(cap))
        conditional_caps = []
        for index, constraint in enumerate(extra_constraints):
            variables = self._check_variables(constraint.variables, "constraint variables")
            conditioning = self._check_variables(constraint.conditioning, "constraint conditioning")
            coefficient = self._check_objective(variables, conditioning, constraint.coefficient)
            if constraint.log2_bound == -math.inf:
                # A zero norm/cardinality of an enforced helper certifies that
                # the semijoin output is empty. No nonempty distribution has
                # entropy bounded by negative infinity.
                self.empty = True
                continue
            if not math.isfinite(constraint.log2_bound):
                raise ValueError("extra constraint log2_bound must be finite or negative infinity")
            # H(V)-c*H(U) <= H(V) for 0<=c<=1. A cap already
            # implied by a known H(V) bound is redundant; tiny positive caps
            # beside exact zero-entropy base constraints can upset GLOP.
            if constraint.log2_bound >= self._entropy_upper(variables):
                continue
            self.solver.Add(
                self._h[variables] - coefficient * self._h[conditioning] <= constraint.log2_bound,
                f"Derived {index}: {constraint.label}",
            )
            conditional_caps.append((variables, conditioning, coefficient, constraint.log2_bound))
        # Conditional caps can certify finite entropy bounds even if a caller
        # omitted base statistics for some variables. Propagate a bounded
        # number of rounds through the derived supports; every round is valid.
        for _ in range(len(conditional_caps) + 1):
            changed = False
            for variables, conditioning, coefficient, rhs in conditional_caps:
                u = self._entropy_upper(conditioning)
                if coefficient == 0 or math.isfinite(u):
                    cap = rhs if coefficient == 0 else rhs + coefficient * u
                    if cap >= 0:
                        changed |= self._add_cap(variables, cap)
            if not changed:
                break
        self._solver_variables = tuple(self.solver.variables())
        self._dual_rows = tuple(
            (constraint, tuple((index, value) for index, variable in enumerate(self._solver_variables)
                               if (value := constraint.GetCoefficient(variable)) != 0),
             constraint.lb(), constraint.ub())
            for constraint in self.solver.constraints()
        )
        logical_supports = {variable.index(): variables for variables, variable in self._h.items()}
        self._entropy_uppers = tuple(self._entropy_upper(logical_supports[target.index()])
                                     for target in self._solver_variables)
        self._lock = RLock()
        self._results: dict[tuple[Any, ...], BoundResult] = {}

    def _add_cap(self, variables: tuple[str, ...], cap: float) -> bool:
        if cap < self._caps.get(variables, math.inf):
            self._caps[variables] = math.nextafter(cap, math.inf)
            return True
        return False

    def _entropy_upper(self, variables: tuple[str, ...]) -> float:
        if not variables:
            return 0.0
        target = set(variables)
        whole = min((cap for support, cap in self._caps.items() if target <= set(support)),
                    default=math.inf)
        singletons = [min((cap for support, cap in self._caps.items() if variable in support),
                          default=math.inf) for variable in variables]
        if all(math.isfinite(cap) for cap in singletons):
            whole = min(whole, math.nextafter(math.fsum(singletons), math.inf))
        return whole

    def _dual_upper_bound(self, raw: float) -> tuple[float, float, float, float]:
        """Repair any sign-valid dual using certified entropy upper bounds.

        For max c*x, x>=0, a signed combination of finite row bounds gives
        (c-residual)*x <= dual_rhs. Add residual_positive[j]*upper[j]. This
        remains an upper bound even when GLOP's dual is only approximately
        feasible. Floating arithmetic is rounded outward with a small guard;
        input norms themselves must already be certified upper bounds.
        """
        objective = self.solver.Objective()
        coefficients: list[list[float]] = [[] for _ in self._solver_variables]
        rhs_terms = []
        for constraint, row, lower, upper in self._dual_rows:
            dual = float(constraint.dual_value())
            if not math.isfinite(dual) or dual == 0:
                continue
            rhs = upper if dual > 0 else lower
            # Dropping a dual with an invalid sign retains a valid combination.
            if not math.isfinite(rhs):
                continue
            rhs_terms.append(dual * rhs)
            for index, coefficient in row:
                coefficients[index].append(dual * coefficient)
        if any(not math.isfinite(value) for value in rhs_terms):
            return math.inf, math.inf, math.inf, math.inf
        eps = sys.float_info.epsilon
        dual_rhs = math.fsum(rhs_terms)
        arithmetic_guard = 16 * eps * (1 + math.fsum(abs(value) for value in rhs_terms))
        repairs = []
        for index, variable in enumerate(self._solver_variables):
            c = objective.GetCoefficient(variable)
            terms = coefficients[index]
            if not terms and c == 0:
                continue
            if any(not math.isfinite(value) for value in terms):
                return math.inf, math.inf, math.inf, math.inf
            residual_guard = 16 * eps * (1 + abs(c) + math.fsum(abs(value) for value in terms))
            residual = max(0.0, math.nextafter(c - math.fsum(terms) + residual_guard, math.inf))
            if residual:
                upper = self._entropy_uppers[index]
                if not math.isfinite(upper):
                    return math.inf, dual_rhs, math.inf, math.inf
                repairs.append(math.nextafter(residual * upper, math.inf))
        repair = math.fsum(repairs)
        candidate = max(0.0, raw, math.fsum((dual_rhs, repair, arithmetic_guard)))
        guard = arithmetic_guard + 1e-12 * (1 + abs(raw) + abs(candidate))
        result = math.nextafter(candidate + guard, math.inf)
        return result, dual_rhs, repair, guard

    def _check_variables(self, values: Sequence[str], label: str) -> tuple[str, ...]:
        values = _variables(values, label)
        if not set(values) <= set(self.variables):
            raise ValueError(f"{label} contains variables outside the CQ: {values}")
        return values

    @staticmethod
    def _check_objective(head: tuple[str, ...], conditioning: tuple[str, ...], coefficient: float) -> float:
        coefficient = float(coefficient)
        if not math.isfinite(coefficient) or not 0 <= coefficient <= 1:
            raise ValueError("coefficient must be between zero and one")
        if not set(conditioning) <= set(head):
            raise ValueError("conditioning variables must be contained in the head")
        return coefficient

    def bound(self, head: Sequence[str], *, conditioning: Sequence[str] = (),
              coefficient: float = 0.0) -> BoundResult:
        head = self._check_variables(head, "head")
        conditioning = self._check_variables(conditioning, "conditioning")
        coefficient = self._check_objective(head, conditioning, coefficient)
        key = head, conditioning, coefficient
        with self._lock:
            if key in self._results:
                return self._results[key]
            if self.empty:
                result = BoundResult(0.0, -math.inf, "empty", (), head, conditioning,
                                     coefficient, self.source_files)
            else:
                self.solver.Maximize(self._h[head] - coefficient * self._h[conditioning])
                status = self.solver.Solve()
                # GLOP presolve can classify a trivially unbounded model as
                # INFEASIBLE. Distinguish the cases before exposing its status.
                if status == self.pywraplp.Solver.INFEASIBLE:
                    self.solver.SetSolverSpecificParametersAsString("use_preprocessing: false")
                    status = self.solver.Solve()
                    self.solver.SetSolverSpecificParametersAsString("use_preprocessing: true")
                if status == self.pywraplp.Solver.OPTIMAL:
                    raw = max(0.0, self.solver.Objective().Value())
                    log_bound, dual, repair, guard = self._dual_upper_bound(raw)
                    try:
                        value = math.exp2(log_bound)
                    except OverflowError:
                        value = math.inf
                    active = tuple((constraint.name(), float(constraint.dual_value()))
                                   for constraint in self.solver.constraints()
                                   if constraint.dual_value() > 1e-9)
                    result = BoundResult(value, log_bound, "optimal", active, head,
                                         conditioning, coefficient, self.source_files,
                                         raw, dual, repair, guard)
                else:
                    # A numerical failure is never turned into a finite bound.
                    names = {self.pywraplp.Solver.UNBOUNDED: "unbounded",
                             self.pywraplp.Solver.INFEASIBLE: "infeasible",
                             self.pywraplp.Solver.ABNORMAL: "abnormal",
                             self.pywraplp.Solver.NOT_SOLVED: "not_solved"}
                    result = BoundResult(math.inf, math.inf, names.get(status, str(status)),
                                         (), head, conditioning, coefficient, self.source_files)
            self._results[key] = result
            return result

    def export_lp(self) -> str:
        return self.solver.ExportModelAsLpFormat(False)


@lru_cache(maxsize=64)
def _cached_oracle(atoms: tuple[Any, ...], statistics: tuple[Any, ...],
                   projection_caps: tuple[Any, ...], extra_constraints: tuple[Any, ...],
                   lpbound_path: str | None, max_variables: int) -> BoundOracle:
    return BoundOracle(dict(atoms), dict(statistics), dict(projection_caps), extra_constraints,
                       lpbound_path=lpbound_path, max_variables=max_variables)


def bound(
    atoms: Mapping[str, Sequence[str]],
    head: Sequence[str],
    statistics: Mapping[tuple[str, str], Sequence[float]],
    projection_caps: Mapping[tuple[str, ...], float] | None = None,
    extra_constraints: Sequence[EntropyConstraint] = (),
    *,
    conditioning: Sequence[str] = (),
    coefficient: float = 0.0,
    lpbound_path: str | Path | None = None,
    max_variables: int = 9,
) -> BoundResult:
    """Bound a projected CQ; repeated inputs reuse the same official LP model."""
    normalized_constraints = tuple(
        EntropyConstraint(_variables(item.variables, "constraint variables"),
                          _variables(item.conditioning, "constraint conditioning"),
                          float(item.coefficient), float(item.log2_bound), item.label)
        for item in extra_constraints
    )
    oracle = _cached_oracle(
        tuple((alias, _variables(variables, "atom")) for alias, variables in sorted(atoms.items())),
        tuple((tuple(key), tuple(float(value) for value in values))
              for key, values in sorted(statistics.items())),
        tuple(sorted((_variables(variables, "projection cap"), float(cap))
                     for variables, cap in (projection_caps or {}).items())),
        normalized_constraints, str(lpbound_path) if lpbound_path is not None else None, max_variables,
    )
    return oracle.bound(head, conditioning=conditioning, coefficient=coefficient)
