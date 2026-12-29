FROM python:3-alpine

WORKDIR /app

# Install project requirements.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy main script.
COPY router.py .

CMD [ "python", "./router.py" ]

