FROM python:3.13-alpine
WORKDIR /app
COPY node.py .
CMD ["python3", "-u", "node.py"]
