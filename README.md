# Backup runner for the overnight brief

Runs the daily news brief when the main repository's GitHub Actions minutes have run out.
Public on purpose, because public repositories get unlimited free Actions minutes.

It contains only the brief script, its theme list (`data/ecosystem/signals.csv`), a short list of ownership facts,
and a list of company ids. API keys are stored as repository secrets, not in the code.
