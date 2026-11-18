"""Compatibility entry point for the split_plan package."""
from split_plan.generator import (
    GenViews,
    Parse,
    Relation,
    TreeNode,
    ask_for_plan,
    collect,
    gyo,
    main,
    merge,
    print_tree,
    rel_table,
    sql_gen,
    table_name,
)


if __name__ == '__main__':
    main()
