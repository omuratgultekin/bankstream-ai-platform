"""Exact interventional SHAP values for the fitted linear log-odds model."""
import numpy as np


def linear_background(model, inputs):
    transformed = model[:-1].transform(inputs)
    means = np.asarray(transformed.mean(axis=0)).reshape(-1)
    classifier = model.named_steps["classifier"]
    coefficients = classifier.coef_[0]
    baseline = float(classifier.intercept_[0] + np.dot(coefficients, means))
    names = model.named_steps["preprocessor"].get_feature_names_out().tolist()
    return {"method": "interventional linear SHAP", "output_space": "log_odds",
            "feature_names": names, "background_mean": means.tolist(), "baseline": baseline}


def explain_linear(model, inputs, background, top=5):
    transformed = model[:-1].transform(inputs)
    if hasattr(transformed, "toarray"):
        transformed = transformed.toarray()
    coefficients = model.named_steps["classifier"].coef_[0]
    contributions = (np.asarray(transformed) - np.asarray(background["background_mean"])) * coefficients
    names = background["feature_names"]
    results = []
    for values in contributions:
        ordered = np.argsort(np.abs(values))[::-1][:top]
        results.append({
            "baseline_log_odds": background["baseline"],
            "log_odds": float(background["baseline"] + values.sum()),
            "contributions": [{"feature": names[i], "log_odds": float(values[i])} for i in ordered],
            "other_log_odds": float(values.sum() - values[ordered].sum()),
        })
    return results
