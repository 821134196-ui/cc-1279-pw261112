.PHONY: run test check clean

# Run the fixed event script (quota scheduler + naive baseline + audit).
run:
	python3 run_scenario.py

# Same, quiet machine-readable line plus artifacts.
run-quiet:
	python3 run_scenario.py --quiet

# Full stdlib unittest suite (also collectable by pytest).
test:
	python3 -m unittest discover -s tests -v

# Compile-check every module.
check:
	python3 -m py_compile halflink/*.py run_scenario.py tests/*.py

clean:
	rm -rf artifacts __pycache__ halflink/__pycache__ tests/__pycache__ .pytest_cache
