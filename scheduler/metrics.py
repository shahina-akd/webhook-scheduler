"""Writes metrics in the text format that Prometheus reads."""

# name: (type, help text)
METRICS = {
    "webhook_jobs": ("gauge", "Jobs by state."),
    "webhook_attempts_total": ("counter", "Finished delivery attempts by outcome."),
    "webhook_endpoints": ("gauge", "Endpoints by health."),
    "webhook_in_flight": ("gauge", "Deliveries in progress."),
    "webhook_oldest_due_job_seconds": (
        "gauge",
        "How long the oldest due job of a healthy endpoint has been waiting.",
    ),
}


def render(rows):
    """Each row has a metric, a label, a label_value, and a value.

    Labels are our own state names, so they never need escaping.
    """
    lines = []
    for name, (kind, help_text) in METRICS.items():
        lines += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}"]
        for row in rows:
            if row["metric"] == name:
                label = f'{{{row["label"]}="{row["label_value"]}"}}' if row["label"] else ""
                lines.append(f"{name}{label} {float(row['value'])}")
    return "\n".join(lines) + "\n"
