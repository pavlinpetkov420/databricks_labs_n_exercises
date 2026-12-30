import sys, os, pytest
sys.dont_write_bytecode = True

if len(sys.argv) > 1:                       # on Databricks: tests dir passed as a task parameter
    tests_dir = sys.argv[1]
else:                                       # local run: python src/run_tests.py
    tests_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests")

rc = pytest.main([tests_dir, "-q", "-p", "no:cacheprovider"])
if rc != 0:
    raise SystemExit(f"tests failed: {rc}")