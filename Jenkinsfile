pipeline {
    agent any

    options {
        disableConcurrentBuilds()
        skipDefaultCheckout()
    }

    triggers {
        pollSCM('H/2 * * * *')
    }

    environment {
        DOCKER_CLI = '/Applications/Docker.app/Contents/Resources/bin/docker'
        IMAGE_NAME = 'iot-monitoring-dashboard'
        CONTAINER_NAME = 'iot-dashboard'
        HOST_PORT = '5002'
        MQTT_BROKER = '192.168.232.253'
        MQTT_PORT = '1883'
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Test') {
            steps {
                sh '''
                    "$DOCKER_CLI" run --rm \
                      -v "$WORKSPACE:/app:ro" \
                      -w /app \
                      python:3.12-slim \
                      sh -c '
                        pip install --no-cache-dir -r requirements.txt &&
                        PYTHONPYCACHEPREFIX=/tmp/pycache python -m py_compile app.py mqtt_handler.py test_app.py &&
                        python -m pytest -v -p no:cacheprovider &&
                        python -c "from app import create_app; c = create_app(start_mqtt=False).test_client(); assert c.get(chr(47)).status_code == 200; assert c.get(chr(47) + chr(97) + chr(112) + chr(105) + chr(47) + chr(115) + chr(101) + chr(110) + chr(115) + chr(111) + chr(114) + chr(115)).status_code == 200"
                      '
                '''
            }
        }

        stage('Build') {
            steps {
                sh '''
                    "$DOCKER_CLI" build \
                      -t "$IMAGE_NAME:$BUILD_NUMBER" .
                '''
            }
        }

        stage('Deploy') {
            steps {
                sh '''
                    "$DOCKER_CLI" rm -f "$CONTAINER_NAME" || true

                    "$DOCKER_CLI" run -d \
                      --name "$CONTAINER_NAME" \
                      -p "127.0.0.1:$HOST_PORT:5000" \
                      -e "MQTT_BROKER=$MQTT_BROKER" \
                      -e "MQTT_PORT=$MQTT_PORT" \
                      "$IMAGE_NAME:$BUILD_NUMBER"
                '''
            }
        }

        stage('Verify') {
            steps {
                sh '''
                    sleep 3

                    curl --fail \
                      --retry 10 \
                      --retry-delay 2 \
                      --retry-all-errors \
                      --connect-timeout 5 \
                      --max-time 10 \
                      "http://127.0.0.1:$HOST_PORT/health"

                    curl --fail \
                      --retry 5 \
                      --retry-delay 2 \
                      --retry-all-errors \
                      --connect-timeout 5 \
                      --max-time 10 \
                      "http://127.0.0.1:$HOST_PORT/api/sensors"
                '''
            }
        }
    }

    post {
        success {
            echo 'IoT Monitoring Dashboard deployed successfully.'
        }

        failure {
            echo 'Pipeline failed. Check console output.'

            sh '''
                "$DOCKER_CLI" ps -a --filter "name=$CONTAINER_NAME" || true
                "$DOCKER_CLI" logs --tail 50 "$CONTAINER_NAME" || true
            '''
        }
    }
}
