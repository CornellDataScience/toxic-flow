# One command from data/raw/ to the markout report (M10). Stages reuse their outputs when provenance matches.
PY ?= .venv/bin/python

.PHONY: report report-force test test-realdata

report:
	$(PY) scripts/make_markout_report.py

report-force:
	$(PY) scripts/make_markout_report.py --force

test:
	$(PY) -m pytest -q

test-realdata:
	$(PY) -m pytest -q --realdata
