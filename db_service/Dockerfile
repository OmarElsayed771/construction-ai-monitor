# Use a lightweight Python image
FROM python:3.9-slim

# Set the working directory inside the container
WORKDIR /app

# Copy the requirements file first (for faster building)
COPY requirements.txt .

# Install the necessary libraries
RUN pip install --no-cache-dir -r requirements.txt

# Copy your consumer script into the container
COPY consumer.py .

# Run the script when the container starts
CMD ["python", "consumer.py"]