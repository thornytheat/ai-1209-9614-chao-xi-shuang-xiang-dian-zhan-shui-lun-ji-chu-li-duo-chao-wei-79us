.PHONY: test demo bench fault-replay serve clean

PYTHONPATH := src
PYTHON := python3

test:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m tidal_turbine_revert.cli demo

bench:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m tidal_turbine_revert.cli bench --items 400

fault-replay:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m tidal_turbine_revert.cli fault-replay

serve:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m tidal_turbine_revert.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} +
	rm -f *.sqlite3 *.sqlite3-wal *.sqlite3-shm
