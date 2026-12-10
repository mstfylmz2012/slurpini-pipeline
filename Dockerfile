FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Default: run the whole pipeline on the small seed dataset (no internet / Vivino needed).
# run_pipeline.py is written in step 2; until then use: docker run <image> python -m pytest -q
CMD ["python", "run_pipeline.py", "--source", "seed"]
