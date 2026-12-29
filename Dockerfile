FROM python:3-alpine

WORKDIR /app

# Install development packages to build packages that require it.
RUN apk update && apk add \
	python3-dev \
	gcc \
	libc-dev \
	libffi-dev \
	&& rm -rf /var/cache/apk/*

# Install project requirements.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy main script.
COPY router.py .

CMD [ "python", "./router.py" ]

