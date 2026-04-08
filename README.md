# 🏗️ AI-Driven Construction Equipment Activity Monitor

A real-time Computer Vision and IoT pipeline that tracks heavy machinery utilization. This system uses YOLOv8 for object detection and Sparse Optical Flow with Global Motion Compensation (GMC) to classify activities (Digging, Swinging, Waiting) while ignoring camera movement.

## 🛠️ Architecture & Dataflow

The project follows an **Event-Driven Microservices** architecture to ensure scalability and fault tolerance:

1. **Vision Service (Producer):** Processes video frames → Detects objects → Calculates real motion → Streams JSON events to Kafka.
2. **Message Broker (Kafka):** Acts as the central nervous system, decoupling the AI logic from the database.
3. **Storage Service (Consumer):** Listens to Kafka topics and writes normalized data to PostgreSQL.
4. **Database (Postgres):** Persists equipment logs using Docker Volumes (data survives container restarts).
5. **Analytics Dashboard (Gradio):** Queries the database every 5 seconds to provide a live management overview.

---

## 🚀 Getting Started

### 1. Prerequisites
- **Docker Desktop** (Ensures Kafka and Postgres run correctly)
- **Python 3.9+** (Conda recommended)
- **Git**

### 2. Infrastructure Setup (Docker)
Start the core services (Kafka, Zookeeper, and PostgreSQL):
```bash
docker-compose up -d
Verify they are running with docker ps

3.Local Environment Setup for  the AI and Dashboard services:
    pip install ultralytics opencv-python confluent-kafka psycopg2-binary gradio pandas sqlalchemy
4. Running the Pipeline
Step A: Start the Database Storage Service
This service listens to Kafka and saves incoming AI data to Postgres.

Bash
docker-compose up --build db-service
Step B: Start the AI Vision Service
This starts the YOLOv8 tracking and motion analysis.

Bash
python cv_service/app.py
Step C: Launch the Live Dashboard
View the equipment statistics in your web browser.

Bash
python dashboard/dashboard.py
Open your browser to: http://127.0.0.1:7860

📊 Database Queries
To inspect the raw data stored in PostgreSQL, run:

Bash
docker exec -it task-db-1 psql -U postgres -c "SELECT * FROM equipment_logs ORDER BY id DESC LIMIT 10;"
🛠️ Tech Stack
AI: YOLOv8, OpenCV (Lucas-Kanade Optical Flow)

Streaming: Confluent Kafka

Storage: PostgreSQL 15

UI: Gradio, Pandas, SQLAlchemy

DevOps: Docker, Docker Compose


---

### Final Project Structure Check
Files are organized like this:
* **`cv_service/app.py`** (The AI Producer)
* **`db_service/consumer.py`** & **`Dockerfile`** (The Storage Consumer)
* **`dashboard/dashboard.py`** (The UI)
* **`docker-compose.yml`** (The Infrastructure)
* **`.gitignore`** (To keep large videos and models off GitHub)
