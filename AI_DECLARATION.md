# AI Declaration

Required by the syllabus AI Policy.

## Tools used

- Claude Code (Anthropic, model Claude Opus 5.5), run in the Claude desktop app on my machine with access to the project folder and Docker.

## What was produced with AI

- Summary of the assignment and lectures, choice of parameters for variant 4.
- `docker-compose.yaml` and `config`, adapted from Listings 3–4 of the assignment.
- `task1_hdfs.sh` (Listings 6–7 plus polling of the NameNode state), `run_nb.sh`.
- Notebooks `01`–`04`, `notebooks/common.py`, `notebooks/timeline.py` (based on Listings 8–14).
- The draft text and layout of the report, `README.md`.

Claude also ran the experiments on my machine, diagnosed failures and repeated the affected measurements.
The problems are listed in section 9 of the report.

Example prompts:
- "прочти лекции и распиши коротко что требует ассайнмент"
- "по обоим таблицам вариант 4 надо выполнить" / "давай приступай"
- "все проверь и отвчет напиши"
- "так; надо все доделать / я кажется все удалил когда место понадобилось"
- "тут как будто ну уж очень много лишнего, нельзя было все выполнить проще?" / "исправь все"

## How the results were verified

- Looked through the executed notebooks in Jupyter: tables, charts and cell outputs.
- Compared the numbers in the report with the raw files in `results/`.
- Read the whole report and checked the conclusions.

## What I did independently

- Installed Docker Desktop and allocated resources to it.
- Controlled the quality of the work: noticed that the project was overcomplicated and had it simplified and corrected.
- Studied the code and the review questions for the oral defense.

## Measurements

All numbers in `results/` and in the report come from experiments executed on my machine on 2026-12-18.
They come from several sessions: two DataNodes were killed for lack of memory during the first run of notebook 03,
so everything measured after that moment was discarded and measured again on a healthy cluster (report, section 9).
No measurement was generated or edited by AI.
