# One command from data/raw/ to the markout report (M10). Stages reuse their outputs when provenance matches.
PY ?= .venv/bin/python

.PHONY: report report-force shadow-audit test test-realdata

report:
	$(PY) scripts/make_markout_report.py

report-force:
	$(PY) scripts/make_markout_report.py --force

# The shadow validation four ways (circular as first built, blind, and both with a wrong tracker): data/derived/shadow_audit/
shadow-audit:
	$(PY) scripts/shadow_audit.py

test:
	$(PY) -m pytest -q

test-realdata:
	$(PY) -m pytest -q --realdata
