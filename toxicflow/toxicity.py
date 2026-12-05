"""Toxicity model: label, walk-forward evaluation, baseline vs gradient boosting (Phase 3, Task 13).

Population (D41): the headline queue-aware simulated fills (mode queue_aware, rule cross_fills, 100 ms latency),
one row per fill slice. Label: toxic_1s from the markouts stage (D13: adverse(1 s) < -half-spread). Rows whose
1 s markout is missing (the window left valid data) are dropped.

Evaluation:
    folds       the capture is cut into `n_folds` equal-time blocks; fold k trains on everything before block k
                minus an embargo and tests on block k (expanding window). The embargo (default 120 s) covers the
                60 s volatility window and the 1 s label, so no training row's features or label overlap a test
                row's.
    models      baseline: logistic regression on spread, realized volatility and symbol (BASELINE_FEATURES);
                model: sklearn HistGradientBoostingClassifier on all FEATURES (NaN handled natively).
    metrics     AUC per fold and pooled out of sample, per symbol; the pooled AUC difference (model - baseline)
                with a 95 % block bootstrap over 5-minute blocks (D14); permutation importance (AUC drop) per
                feature, averaged over folds by test size.
    screening   a first look at the closing experiment: in each test fold, drop the fills whose predicted
                probability is above the training fold's (1 - q) quantile, and compare the volume-weighted mean
                net(1 s) of the kept fills with all fills. This is NOT a strategy backtest: cancelling changes
                which later fills happen, and only a re-simulation with a cancel policy measures that.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from toxicflow.bootstrap import bootstrap_for
from toxicflow.conventions import LATENCY_NS, S, TOXIC_HORIZON_NS, horizon_label
from toxicflow.features import BASELINE_FEATURES, FEATURES

LABEL_H = horizon_label(TOXIC_HORIZON_NS)
LABEL = f"toxic_{LABEL_H}"
NET = f"net_bps_{LABEL_H}"
ADVERSE = f"adverse_bps_{LABEL_H}"
EMBARGO_NS = 120 * S
N_FOLDS = 6
SEED = 20261018
CANCEL_SHARES = (0.1, 0.2, 0.3, 0.5)


def headline_fills(sim_fills: pd.DataFrame, latency_ns: int = LATENCY_NS) -> pd.DataFrame:
    """The modelling population: headline queue-aware fills with a defined 1 s label."""
    from toxicflow.simulate import HEADLINE_CROSS_RULE, QUEUE_AWARE

    d = sim_fills[(sim_fills["mode"] == QUEUE_AWARE) & (sim_fills["rule"] == HEADLINE_CROSS_RULE)
                  & (sim_fills["latency_ns"] == latency_ns)]
    d = d[d[LABEL].notna()]
    return d.sort_values("ts_ns", kind="stable")


@dataclass(frozen=True)
class Fold:
    k: int
    train: np.ndarray   # positional indices
    test: np.ndarray
    test_start_ns: int
    test_end_ns: int


def walk_forward_folds(ts_ns, n_folds: int = N_FOLDS, embargo_ns: int = EMBARGO_NS) -> list[Fold]:
    """Expanding-window folds over equal-time blocks. Fold k (1..n_folds-1) tests on block k and trains on rows
    stamped before (block k start - embargo)."""
    ts = np.asarray(ts_ns, np.int64)
    if not len(ts):
        return []
    edges = np.linspace(ts.min(), ts.max() + 1, n_folds + 1).astype(np.int64)
    folds = []
    for k in range(1, n_folds):
        lo, hi = int(edges[k]), int(edges[k + 1])
        test = np.flatnonzero((ts >= lo) & (ts < hi))
        train = np.flatnonzero(ts < lo - embargo_ns)
        if len(test) and len(train):
            folds.append(Fold(k, train, test, lo, hi))
    return folds


def _baseline():
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(max_iter=1000))


def _gbm(seed: int = SEED):
    from sklearn.ensemble import HistGradientBoostingClassifier

    return HistGradientBoostingClassifier(learning_rate=0.05, max_iter=300, max_leaf_nodes=31, min_samples_leaf=200,
                                          l2_regularization=1.0, early_stopping=False, random_state=seed)


def _auc(y, p) -> float:
    from sklearn.metrics import roc_auc_score

    y = np.asarray(y)
    if len(np.unique(y)) < 2:
        return float("nan")
    return float(roc_auc_score(y, p))


def evaluate(df: pd.DataFrame, features=FEATURES, baseline_features=BASELINE_FEATURES, n_folds: int = N_FOLDS,
             embargo_ns: int = EMBARGO_NS, n_repeats: int = 5, seed: int = SEED, importance: bool = True) -> dict:
    """df: one row per fill with ts_ns, symbol, qty, LABEL, NET and the feature columns, sorted by ts_ns."""
    from sklearn.inspection import permutation_importance

    df = df.reset_index(drop=True)
    y = df[LABEL].astype(int).to_numpy()
    X, Xb = df[list(features)], df[list(baseline_features)]
    folds = walk_forward_folds(df["ts_ns"], n_folds, embargo_ns)
    p_model = np.full(len(df), np.nan)
    p_base = np.full(len(df), np.nan)
    fold_of = np.zeros(len(df), int)
    fold_rows, imp_sum, imp_n = [], np.zeros(len(features)), 0
    screen = []
    for f in folds:
        m, b = _gbm(seed), _baseline()
        m.fit(X.iloc[f.train], y[f.train])
        b.fit(Xb.iloc[f.train], y[f.train])
        p_model[f.test] = m.predict_proba(X.iloc[f.test])[:, 1]
        p_base[f.test] = b.predict_proba(Xb.iloc[f.test])[:, 1]
        fold_of[f.test] = f.k
        fold_rows.append({"fold": f.k, "train": int(len(f.train)), "test": int(len(f.test)),
                          "toxic_share_test": float(y[f.test].mean()),
                          "auc_model": _auc(y[f.test], p_model[f.test]), "auc_baseline": _auc(y[f.test], p_base[f.test])})
        if importance and len(np.unique(y[f.test])) == 2:
            r = permutation_importance(m, X.iloc[f.test], y[f.test], scoring="roc_auc", n_repeats=n_repeats,
                                       random_state=seed)
            imp_sum += r.importances_mean * len(f.test)
            imp_n += len(f.test)
        # screening thresholds from the training fold's own predictions (no test-fold information)
        p_train = m.predict_proba(X.iloc[f.train])[:, 1]
        pb_train = b.predict_proba(Xb.iloc[f.train])[:, 1]
        for q in CANCEL_SHARES:
            screen.append({"fold": f.k, "q": q, "thr_model": float(np.quantile(p_train, 1 - q)),
                           "thr_base": float(np.quantile(pb_train, 1 - q))})
    oos = np.isfinite(p_model)
    res = {"n_rows": int(len(df)), "n_oos": int(oos.sum()), "toxic_share": float(y.mean()) if len(y) else None,
           "folds": fold_rows, "features": list(features), "baseline_features": list(baseline_features),
           "embargo_s": embargo_ns / S, "n_folds": n_folds}
    if not oos.any():
        return res
    d = df.loc[oos].assign(p_model=p_model[oos], p_base=p_base[oos], fold=fold_of[oos])
    yo = y[oos]
    res["auc_model"] = _auc(yo, d["p_model"])
    res["auc_baseline"] = _auc(yo, d["p_base"])
    bs = bootstrap_for(d["ts_ns"])
    est = bs.stat(lambda yy, pm, pb: _auc(yy, pm) - _auc(yy, pb), d["ts_ns"], yo, d["p_model"].to_numpy(),
                  d["p_base"].to_numpy())
    res["auc_diff"] = est.as_dict()
    res["by_symbol"] = {sym: {"n": int(len(g)), "toxic_share": float(g[LABEL].mean()),
                              "auc_model": _auc(g[LABEL].astype(int), g["p_model"]),
                              "auc_baseline": _auc(g[LABEL].astype(int), g["p_base"])}
                        for sym, g in d.groupby("symbol")}
    if imp_n:
        imp = pd.Series(imp_sum / imp_n, index=list(features)).sort_values(ascending=False)
        res["importance"] = {k: float(v) for k, v in imp.items()}
    res["screening"] = _screening(d, pd.DataFrame(screen), bs)
    res["predictions"] = d[["ts_ns", "symbol", "p_model", "p_base"]].assign(y=yo)
    return res


def _screening(d: pd.DataFrame, thr: pd.DataFrame, bs) -> list[dict]:
    """Volume-weighted mean net(1 s) of the fills kept after dropping those above their fold's threshold (set
    from that fold's training predictions, so no test-fold information)."""
    rows = []
    ts = d["ts_ns"].to_numpy()
    w = d["qty"].to_numpy(float)
    net = d[NET].to_numpy(float)
    all_est = bs.mean(ts, net, w)
    for q in CANCEL_SHARES:
        t = thr[thr["q"] == q].set_index("fold")
        tm = t["thr_model"].reindex(d["fold"]).to_numpy()
        tb = t["thr_base"].reindex(d["fold"]).to_numpy()
        keep_m, keep_b = d["p_model"].to_numpy() <= tm, d["p_base"].to_numpy() <= tb
        em = bs.diff(ts[keep_m], net[keep_m], ts, net, w[keep_m], w)
        eb = bs.diff(ts[keep_b], net[keep_b], ts, net, w[keep_b], w)
        rows.append({"cancel_share_target": q,
                     "cancel_share_model": float(1 - np.average(keep_m, weights=w)),
                     "cancel_share_baseline": float(1 - np.average(keep_b, weights=w)),
                     "net_all_bps": all_est.value,
                     "net_kept_model_bps": float(np.average(net[keep_m], weights=w[keep_m])) if keep_m.any() else None,
                     "net_kept_baseline_bps": float(np.average(net[keep_b], weights=w[keep_b])) if keep_b.any() else None,
                     "gain_model_bps": em.as_dict(), "gain_baseline_bps": eb.as_dict()})
    return rows


def report_md(res: dict, title: str = "Toxicity model: first walk-forward evaluation") -> str:
    """Markdown summary of evaluate()'s result."""
    def f(x, nd=3):
        return "–" if x is None or (isinstance(x, float) and not np.isfinite(x)) else f"{x:.{nd}f}"

    L = [f"# {title}", "",
         f"Population: headline queue-aware fills with a {LABEL_H} label: {res['n_rows']:,} rows, "
         f"{res['n_oos']:,} out of sample. Toxic share: {f(res.get('toxic_share'), 3)}.",
         f"Walk-forward: {res['n_folds']} equal-time blocks, expanding window, embargo {res['embargo_s']:.0f} s.", ""]
    if "auc_model" in res:
        d = res["auc_diff"]
        L += ["## Headline", "",
              "| | AUC (pooled out of sample) |", "|---|---|",
              f"| Baseline (spread, volatility, symbol) | {f(res['auc_baseline'])} |",
              f"| Gradient boosting (all features) | {f(res['auc_model'])} |",
              f"| Difference, 95% block-bootstrap CI | {f(d['value'])} [{f(d['low'])}, {f(d['high'])}] |", ""]
        L += ["## By symbol", "", "| symbol | n | toxic share | AUC baseline | AUC model |", "|---|---|---|---|---|"]
        for sym, r in res["by_symbol"].items():
            L.append(f"| {sym} | {r['n']:,} | {f(r['toxic_share'])} | {f(r['auc_baseline'])} | {f(r['auc_model'])} |")
        L += ["", "## Folds", "", "| fold | train | test | toxic share | AUC baseline | AUC model |",
              "|---|---|---|---|---|---|"]
        for r in res["folds"]:
            L.append(f"| {r['fold']} | {r['train']:,} | {r['test']:,} | {f(r['toxic_share_test'])} | "
                     f"{f(r['auc_baseline'])} | {f(r['auc_model'])} |")
    if res.get("importance"):
        L += ["", "## Permutation importance (AUC drop, averaged over folds)", "", "| feature | AUC drop |", "|---|---|"]
        L += [f"| {k} | {v:+.4f} |" for k, v in res["importance"].items()]
    if res.get("screening"):
        L += ["", f"## Screening: drop the fills predicted most toxic (net {LABEL_H}, bps, volume-weighted)", "",
              "Not a strategy backtest: dropping fills after the fact ignores which later fills a cancel would cause.",
              "", "| target drop share | dropped (model) | net kept, model | gain vs all, model [CI] | "
              "net kept, baseline | gain vs all, baseline [CI] |", "|---|---|---|---|---|---|"]
        for r in res["screening"]:
            gm, gb = r["gain_model_bps"], r["gain_baseline_bps"]
            L.append(f"| {r['cancel_share_target']:.0%} | {r['cancel_share_model']:.0%} | {f(r['net_kept_model_bps'])} | "
                     f"{f(gm['value'])} [{f(gm['low'])}, {f(gm['high'])}] | {f(r['net_kept_baseline_bps'])} | "
                     f"{f(gb['value'])} [{f(gb['low'])}, {f(gb['high'])}] |")
        L.append(f"\nAll fills: net {f(res['screening'][0]['net_all_bps'])} bps.")
    L += ["", "## Caveats", "",
          "- One 12 h capture: a single regime, and only a few folds. Treat AUCs as a first read, not a result.",
          "- Fill slices of one order share most features and labels; the block bootstrap accounts for time "
          "clustering, not for that duplication.",
          "- Features stop at fill time minus 100 ms. Post-fill facts (aggressor size, cleared level, mechanism) "
          "are excluded on purpose."]
    return "\n".join(L) + "\n"
