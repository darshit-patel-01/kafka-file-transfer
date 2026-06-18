# Kafka File Transfer POC 🚀

A Proof of Concept demonstrating large file transfer over Apache Kafka 
using a chunking mechanism, built with Spring Boot and containerized 
with Docker.

## 📌 Features
- Split large files into configurable chunks and send over Kafka
- Reassemble chunks on consumer side in correct order
- Supports any file type (PDF, images, documents)
- Fully containerized with Docker and Docker Compose
- Cross-platform file path handling

## 🛠️ Tech Stack
- Java 17
- Spring Boot 3.2.5
- Apache Kafka
- Zookeeper
- Docker & Docker Compose
- Maven

## 📁 Project Structure
kafka-demo/
├── src/
│   └── main/java/com/darshit/kafka/
│       ├── producer/        # File chunk producer
│       ├── consumer/        # File chunk consumer
│       └── config/          # Kafka configuration
├── test-files/              # Sample files for testing
├── Dockerfile               # Multi-stage Docker build
├── docker-compose.yml       # Zookeeper + Kafka + App
└── README.md

## ⚙️ How It Works
1. Producer reads file and splits into 512KB chunks
2. Each chunk is sent to Kafka topic with metadata headers
   (fileId, chunkIndex, totalChunks, fileName)
3. Consumer receives chunks and stores in TreeMap (sorted by index)
4. Once all chunks received, file is reassembled in correct order
5. Reassembled file saved to output directory

## 🚀 Getting Started

### Prerequisites
- Docker Desktop installed and running
- Git

### Run with Docker
# Clone the repo
git clone https://github.com/darshit-patel-01/kafka-demo.git
cd kafka-demo

# Start everything (Zookeeper + Kafka + App)
docker-compose up --build

### Run Locally
# Make sure Kafka is running on localhost:9092
mvn spring-boot:run

## 📋 Configuration
| Property | Default | Description |
|---|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 | Kafka broker address |
| application.kafka.max.chunk.size | 512 | Chunk size in KB |
| application.kafka.file.output.dir | /kafka-demo/output/ | Output directory |

## 🧪 Testing
Once running, open Swagger UI:
http://localhost:8081/swagger-ui/index.html

Use the file transfer API to send a file and watch
it being chunked, transferred, and reassembled.

## 📊 Kafka Topics
| Topic | Description |
|---|---|
| darshit-file-transfer | File chunks transfer topic |
| darshit-test-topic | General message testing topic |

## 🐳 Docker Services
| Service | Port | Description |
|---|---|---|
| kafka-demo | 8081 | Spring Boot application |
| kafka | 9092 | Kafka broker |
| zookeeper | 2181 | Zookeeper for Kafka metadata |

## 📝 Key Learnings
- Kafka message size limits and chunking strategy
- Docker multi-stage builds for smaller images
- Docker Compose for multi-container orchestration
- Container networking (service name vs localhost)
- Environment variable based configuration

## 🔮 Future Improvements
- Add Redis for persistent chunk storage
- Implement exactly-once delivery semantics
- Add progress tracking API
- Deploy to Kubernetes
- Add file encryption for secure transfer

## 👨‍💻 Author
Darshit