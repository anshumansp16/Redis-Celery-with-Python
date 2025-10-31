#!/bin/bash
# Setup script for Celery Test Application

echo "=========================================="
echo "Celery Test Application - Setup"
echo "=========================================="

# Check Python
echo "Checking Python installation..."
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 is not installed"
    exit 1
fi
echo "✓ Python 3 found: $(python3 --version)"

# Check Redis (Homebrew or Docker)
echo "Checking Redis installation..."
if command -v redis-server &> /dev/null; then
    echo "✓ Redis found (Homebrew): $(redis-server --version | head -n 1)"
    REDIS_TYPE="homebrew"
elif command -v docker &> /dev/null; then
    echo "✓ Docker found: $(docker --version)"
    REDIS_TYPE="docker"
else
    echo "❌ Neither Redis nor Docker is installed"
    echo ""
    echo "Please install Redis via Homebrew:"
    echo "  brew install redis"
    echo "  brew services start redis"
    echo ""
    echo "Or install Docker Desktop:"
    echo "  brew install --cask docker"
    exit 1
fi

# Create virtual environment
echo ""
echo "Creating virtual environment..."
python3 -m venv venv
echo "✓ Virtual environment created"

# Activate virtual environment
echo ""
echo "Activating virtual environment..."
source venv/bin/activate
echo "✓ Virtual environment activated"

# Install dependencies
echo ""
echo "Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt
echo "✓ Dependencies installed"

# Start Redis
echo ""
echo "Starting Redis..."
if [ "$REDIS_TYPE" = "homebrew" ]; then
    # Check if Redis is already running
    if redis-cli ping &> /dev/null; then
        echo "✓ Redis is already running"
    else
        echo "Starting Redis via Homebrew..."
        brew services start redis
        sleep 2
        if redis-cli ping &> /dev/null; then
            echo "✓ Redis started successfully"
        else
            echo "⚠️  Redis may need a moment to start. Try: brew services start redis"
        fi
    fi
elif [ "$REDIS_TYPE" = "docker" ]; then
    docker-compose up -d
    sleep 3
    echo "✓ Redis started via Docker"
fi

# Make scripts executable
echo ""
echo "Making scripts executable..."
if [ -f "test_api.py" ]; then
    chmod +x test_api.py 2>/dev/null || true
fi
if [ -f "app/test_api.py" ]; then
    chmod +x app/test_api.py 2>/dev/null || true
fi
echo "✓ Scripts are executable"

# Create logs directory
echo ""
echo "Creating logs directory..."
mkdir -p logs
echo "✓ Logs directory created"

echo ""
echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "1. Activate venv: source venv/bin/activate"
echo "2. Start API (auto-starts workers): cd app && python main.py"
echo "3. Test (in another terminal): cd app && python test_api.py"
echo ""
echo "API Documentation: http://localhost:8000/docs"
echo "See QUICKSTART.md for detailed instructions"
echo "=========================================="
