"""Import ordered Datalog plans while retaining their native set boundaries.

Single-use, full-variable producers inline into their caller's join pipeline.
Native materialized producers and set projections remain named producers; their
references apply only a positional variable rename.  Each named producer has a
separate tree that the pipeline splitter can optimize before it is consumed.
"""

from __future__ import annotations

from copy import deepcopy
import hashlib

from datalog_to_sql.translate import Atom, dependency_order

from .planner import Compiler, identity, provenance, q, variables


def import_program(program, original_manifest):
    """Return a JSON-compatible document for a supported nonrecursive program.

    ``original_manifest`` is the manifest returned by ``compile_cte_program``.
    It supplies the actual materialization policy rather than inferring a new
    one from expanded references.  Projection is supported at its native set
    boundary; arithmetic, constants, unions and aggregate plans are rejected.
    """
    definitions = program.definitions()
    order = dependency_order(program)
    stages = {stage["relation"]: stage for stage in original_manifest["stages"]}
    native_materialized = {
        name: stages[name].get("materialization") == "MATERIALIZED"
        for name in order if name not in program.inputs
    }
    rules = {}
    projects = {}
    for name in order:
        if name in program.inputs:
            continue
        choices = definitions[name]
        if len(choices) != 1:
            raise ValueError(f"Multiple-rule producer is unsupported: {name}")
        rule = choices[0]
        head = rule.head.arguments
        if (any(not isinstance(v, str) or v == "_" for v in head)
                or len(set(head)) != len(head)):
            raise ValueError(f"Expected distinct, named variable head: {name}")
        if not rule.body or any(not isinstance(lit, Atom) for lit in rule.body):
            raise ValueError(f"Only positive atom-only rule bodies are supported: {name}")
        body_variables = set()
        anonymous = False
        for lit in rule.body:
            if any(not isinstance(v, str) for v in lit.arguments):
                raise ValueError(f"Constants and aggregate arguments are unsupported: {name}")
            named = [v for v in lit.arguments if v != "_"]
            if len(set(named)) != len(named):
                raise ValueError(f"Repeated variables within a call are unsupported: {name}/{lit.name}")
            body_variables.update(named)
            anonymous |= "_" in lit.arguments
        if not set(head) <= body_variables:
            raise ValueError(f"Unsafe rule head: {name}")
        rules[name] = rule
        projects[name] = anonymous or body_variables != set(head)

    boundary = {name for name in rules if native_materialized[name] or projects[name]}
    producers = {}
    occurrence = 0
    fresh = 0
    occupied = {v.casefold() for rule in rules.values()
                for lit in (rule.head, *rule.body) for v in lit.arguments
                if isinstance(v, str)}

    def fresh_variable():
        nonlocal fresh
        while True:
            value = f"__pipeline_local_{fresh}"
            fresh += 1
            if value.casefold() not in occupied:
                occupied.add(value.casefold())
                return value

    def occurrence_name(name):
        nonlocal occurrence
        occurrence += 1
        return f"{name}__occurrence_{occurrence}"

    def instantiate(name, arguments):
        if len(set(arguments)) != len(arguments):
            raise ValueError(f"Repeated call variables are unsupported: {name}")
        if name in program.inputs:
            if name != "Arc" or len(arguments) != 2:
                raise ValueError("Only the binary Arc input is supported")
            return {"op": "atom", "name": occurrence_name(name),
                    "table": original_manifest["input_table"],
                    "columns": dict(zip(arguments, original_manifest["input_columns"]))}
        rule = rules[name]
        if name in boundary:
            return {"op": "ref", "name": occurrence_name(name), "producer": name,
                    "columns": dict(zip(arguments, rule.head.arguments))}
        return body_tree(rule, arguments)

    def body_tree(rule, arguments):
        bindings = dict(zip(rule.head.arguments, arguments))
        children = []
        for lit in rule.body:
            actual = []
            for v in lit.arguments:
                if v == "_":
                    actual.append(fresh_variable())
                else:
                    if v not in bindings:
                        bindings[v] = fresh_variable()
                    actual.append(bindings[v])
            children.append(instantiate(lit.name, tuple(actual)))
        node = children[0]
        for child in children[1:]:
            node = {"op": "join", "left": node, "right": child}
        return node

    for name in order:
        if name in boundary:
            rule = rules[name]
            producers[name] = {
                "body": body_tree(rule, rule.head.arguments),
                "head_vars": list(rule.head.arguments),
                "materialized": native_materialized[name],
                "project": projects[name],
            }
    root_rule = rules[program.output]
    root = instantiate(program.output, root_rule.head.arguments)
    return {
        "root": root, "producers": producers,
        "metadata": {
            "output": program.output,
            "output_variables": list(root_rule.head.arguments),
            "source_sha256": hashlib.sha256(program.source.encode()).hexdigest(),
            "input_table": original_manifest["input_table"],
            "input_columns": list(original_manifest["input_columns"]),
            "reachable_order": list(order),
            "native_materialized": sorted(name for name in boundary if native_materialized[name]),
            "set_projections": sorted(name for name in boundary if projects[name]),
            "import_policy": "inline full-variable NOT MATERIALIZED producers; preserve native materialization and DISTINCT projection boundaries",
        },
    }


class DocumentCompiler(Compiler):
    """Compile canonical native producers once, preserving each call mapping."""

    def __init__(self, document):
        super().__init__()
        self.document = document
        self.producer_cache = {}
        self.producer_metadata = {}
        self.active_producers = set()
        self.reference_sources = {}

    def materialize(self, name):
        # Renaming a complete producer does not require a second stored copy.
        # Statistics and both split cases can inline the rename and read the
        # same canonical complete producer.  Native NM projections may acquire
        # an M boundary here only when the split explicitly requires reuse.
        super().materialize(self.reference_sources.get(name, name))

    def compile(self, node):
        if node["op"] != "ref":
            return super().compile(node)
        producer_id = node["producer"]
        if producer_id not in self.document["producers"]:
            raise ValueError(f"Unknown producer reference: {producer_id}")
        producer = self.document["producers"][producer_id]
        heads = tuple(producer["head_vars"])
        mapping = node["columns"]
        if len(set(mapping.values())) != len(mapping) or set(mapping.values()) != set(heads):
            raise ValueError(f"Producer reference must rename every head variable once: {producer_id}")
        if producer_id not in self.producer_cache:
            if producer_id in self.active_producers:
                raise ValueError(f"Recursive producer reference: {producer_id}")
            self.active_producers.add(producer_id)
            body_ref, body_vars = self.compile(producer["body"])
            if not set(heads) <= set(body_vars):
                raise ValueError(f"Producer head is absent from its body: {producer_id}")
            if not producer["project"] and set(heads) != set(body_vars):
                raise ValueError(f"Undeclared projection: {producer_id}")
            selection = ", ".join(q(v) for v in heads)
            ref = self.emit("native_" + producer_id,
                            f"SELECT {'DISTINCT ' if producer['project'] else ''}{selection} FROM {q(body_ref)}",
                            materialized=producer["materialized"])
            self.active_producers.remove(producer_id)
            self.producer_cache[producer_id] = ref
            self.producer_metadata[producer_id] = {
                "cte": ref, "head_vars": heads,
                "native_materialized": producer["materialized"],
                "project": producer["project"],
                "producer_identity": identity(producer),
            }
        canonical = self.producer_cache[producer_id]
        output = variables(node)
        columns = ", ".join(f"{q(mapping[v])} AS {q(v)}" for v in output)
        reference = self.emit("reference_" + producer_id, f"SELECT {columns} FROM {q(canonical)}")
        self.reference_sources[reference] = canonical
        return reference, output


def compile_document(document, count=True):
    """Compile a document after optional independent rewrites of its scopes."""
    compiler = DocumentCompiler(document)
    sql = compiler.sql(document["root"], count=count)
    metadata = {
        "routes": deepcopy(compiler.routes),
        "output_vars": variables(document["root"]),
        "provenance": provenance(document["root"]),
        "producer_identity": identity(document),
        "native_producers": deepcopy(compiler.producer_metadata),
        "ctes": [{"name": c["name"], "materialized": c["materialized"]} for c in compiler.ctes],
    }
    return sql, metadata
