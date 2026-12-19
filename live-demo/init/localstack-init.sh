#!/usr/bin/env bash
set -euo pipefail

REGION="${AWS_DEFAULT_REGION:-us-east-1}"

echo "[localstack-init] Creating SQS queues and SNS fan-out topic in region ${REGION}..."

SHIPPING_DLQ_URL=$(awslocal sqs create-queue --queue-name shipping-dlq --query 'QueueUrl' --output text)
SHIPPING_DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "${SHIPPING_DLQ_URL}" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

REDRIVE_JSON="{\"deadLetterTargetArn\":\"${SHIPPING_DLQ_ARN}\",\"maxReceiveCount\":\"3\"}"
ESCAPED_REDRIVE="${REDRIVE_JSON//\"/\\\"}"

SHIPPING_Q_URL=$(awslocal sqs create-queue \
  --queue-name shipping-q \
  --attributes "{\"VisibilityTimeout\":\"2\",\"RedrivePolicy\":\"${ESCAPED_REDRIVE}\"}" \
  --query 'QueueUrl' --output text)
SHIPPING_Q_ARN=$(awslocal sqs get-queue-attributes --queue-url "${SHIPPING_Q_URL}" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

PAYMENT_Q_URL=$(awslocal sqs create-queue --queue-name payment-q --attributes VisibilityTimeout=2 --query 'QueueUrl' --output text)
PAYMENT_Q_ARN=$(awslocal sqs get-queue-attributes --queue-url "${PAYMENT_Q_URL}" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

NOTIFY_Q_URL=$(awslocal sqs create-queue --queue-name notify-vip-q --attributes VisibilityTimeout=2 --query 'QueueUrl' --output text)
NOTIFY_Q_ARN=$(awslocal sqs get-queue-attributes --queue-url "${NOTIFY_Q_URL}" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

ANALYTICS_Q_URL=$(awslocal sqs create-queue --queue-name analytics-q --attributes VisibilityTimeout=2 --query 'QueueUrl' --output text)
ANALYTICS_Q_ARN=$(awslocal sqs get-queue-attributes --queue-url "${ANALYTICS_Q_URL}" --attribute-names QueueArn --query 'Attributes.QueueArn' --output text)

TOPIC_ARN=$(awslocal sns create-topic --name order-events --query 'TopicArn' --output text)

subscribe_queue() {
  local queue_arn="$1"
  local event_type="$2"
  local sub_arn
  sub_arn=$(awslocal sns subscribe \
    --topic-arn "${TOPIC_ARN}" \
    --protocol sqs \
    --notification-endpoint "${queue_arn}" \
    --attributes "{\"RawMessageDelivery\":\"true\",\"FilterPolicy\":\"{\\\"event_type\\\":[\\\"${event_type}\\\"]}\"}" \
    --query 'SubscriptionArn' --output text)
  echo "[localstack-init] Subscribed ${queue_arn} (${event_type}) -> ${sub_arn}"
}

subscribe_queue "${PAYMENT_Q_ARN}" "order.created"
subscribe_queue "${ANALYTICS_Q_ARN}" "order.created"
subscribe_queue "${SHIPPING_Q_ARN}" "payment.ok"
subscribe_queue "${NOTIFY_Q_ARN}" "payment.ok"

echo "[localstack-init] SQS+SNS topology ready."
