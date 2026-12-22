FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

# The libraries change rarely: installed first, Docker keeps them and the next builds are fast.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY scripts ./scripts
COPY visualization ./visualization

# The programs do not run as root. These folders receive the volumes.
RUN useradd --create-home app \
    && mkdir -p results data/clients/europe data/clients/america data/clients/africa_middle_east \
    && chown -R app results data
USER app
