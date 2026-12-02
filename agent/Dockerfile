FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .
RUN useradd --create-home --uid 10001 agent && chown -R agent /app
USER agent
# Model files (VAD etc.) download at build time unless they fail; then at first start.
RUN python main.py download-files || true
CMD ["python", "main.py", "start"]
