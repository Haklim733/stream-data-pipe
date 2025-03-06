# Dockerfile
FROM huggingface/transformers-pytorch-gpu:latest

# Set the working directory
WORKDIR /app

# Install required Python packages
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


# Copy the application code
COPY . .
