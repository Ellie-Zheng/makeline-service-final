package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
)

// Accept the new hexadecimal order IDs and legacy numeric order IDs.
var orderIDPattern = regexp.MustCompile(`^([0-9a-f]{32}|[0-9]{1,19})$`)

func validOrderID(id string) bool {
	return orderIDPattern.MatchString(id)
}

// Receive orders from Azure Service Bus and persist them before acknowledgement.
func saveOrdersFromServiceBus(ctx context.Context, repo OrderRepo) error {
	connectionString := os.Getenv("AZURE_SERVICEBUS_CONNECTION_STRING")
	queueName := os.Getenv("ORDER_QUEUE_NAME")

	if connectionString == "" || queueName == "" {
		return errors.New("Service Bus configuration is missing")
	}

	// Connect using the credentials provided through Kubernetes Secrets.
	client, err := azservicebus.NewClientFromConnectionString(connectionString, nil)
	if err != nil {
		return fmt.Errorf("failed to create Service Bus client: %w", err)
	}
	defer client.Close(context.Background())

	// Use Peek-Lock to prevent message loss during database failures.
	receiver, err := client.NewReceiverForQueue(queueName, &azservicebus.ReceiverOptions{
		ReceiveMode: azservicebus.ReceiveModePeekLock,
	})
	if err != nil {
		return fmt.Errorf("failed to create Service Bus receiver: %w", err)
	}
	defer receiver.Close(context.Background())

	// Limit the waiting time when there are no new orders in the queue.
	receiveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	messages, err := receiver.ReceiveMessages(receiveCtx, 10, nil)
	cancel()

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return nil
		}
		return fmt.Errorf("failed to receive orders: %w", err)
	}

	for _, message := range messages {
		var order Order

		// Decode the JSON message sent by Order Service.
		if err := json.Unmarshal(message.Body, &order); err != nil || !validOrderID(order.OrderID) {
			log.Printf("Invalid order message received")

			// Move invalid messages to the dead-letter queue.
			if err := receiver.DeadLetterMessage(ctx, message, nil); err != nil {
				return err
			}
			continue
		}

		// Preserve the original order ID and set the initial order status.
		order.Status = Pending

		// Persist the order before removing its message from the queue.
		if err := repo.InsertOrders([]Order{order}); err != nil {
			// Release the message so it can be retried later.
			if abandonErr := receiver.AbandonMessage(ctx, message, nil); abandonErr != nil {
				log.Printf("Failed to abandon message: %v", abandonErr)
			}
			return fmt.Errorf("failed to save order: %w", err)
		}

		// Acknowledge the message only after the order has been saved.
		if err := receiver.CompleteMessage(ctx, message, nil); err != nil {
			return fmt.Errorf("failed to complete message: %w", err)
		}

		log.Printf("Order %s saved and acknowledged", order.OrderID)
	}

	return nil
}