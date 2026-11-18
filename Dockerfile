FROM python:3.12-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && mkdir -p /var/lib/cs-burst-pacer && chown 10001:10001 /var/lib/cs-burst-pacer
COPY pacer.py bypass.py /app/
USER 10001
VOLUME /var/lib/cs-burst-pacer
EXPOSE 9110 9111
CMD ["python3", "/app/pacer.py"]
