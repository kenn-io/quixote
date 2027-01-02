"""scripts/code_size.py adds up functions under names that a person can read."""
from pathlib import Path
import runpy

import pytest

ROOT = Path(__file__).resolve().parents[2]
TOOL = runpy.run_path(str(ROOT / "scripts/code_size.py"))


@pytest.mark.parametrize("name, family", [
    ("quixote::detail::(anonymous namespace)::SortState::Divide(unsigned long)", "quixote::detail::SortState::Divide"),
    ("void quixote::detail::(anonymous namespace)::VisitWinners<long, std::less<std::pair<int, int> > >(long const*)", "quixote::detail::VisitWinners"),
    ("quixote::sql::BindExprNode(quixote::sql::PlannerState&)::{lambda(auto:1 const&)#3}::operator()<int>(int const&) const", "quixote::sql::BindExprNode"),
    ("quixote::sql::BindExprNode(quixote::sql::PlannerState&) [clone .cold]", "quixote::sql::BindExprNode"),
    ("quixote::Runtime::operator->() const", "quixote::Runtime::operator{}"),
    ("memcpy", "memcpy"),
])
def test_all_instances_of_a_function_have_one_name(name, family):
    assert TOOL["family"](name) == family


def test_parts_of_the_engine():
    wanted = {"src/sql/planner.cc": "SQL", "src/kernels_group.cc": "groupings", "src/kernels_project.cc": "kernels", "src/sort.cc": "sorts and windows",
              "src/vendor/parquet/parquet_types.cpp": "vendored code", "src/parquet/scan.cc": "Parquet", "": "C++ library and start"}
    assert {source: TOOL["part_of"](source) for source in wanted} == wanted
