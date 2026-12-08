package storage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/samuel/orderflow/internal/conv"
	"github.com/samuel/orderflow/internal/domain"
)

// DynamoDBTable is the production DynamoTable backed by the AWS SDK v2 client.
type DynamoDBTable struct {
	client *dynamodb.Client
	table  string
}

// NewDynamoDBTable wraps a DynamoDB client and table name.
func NewDynamoDBTable(client *dynamodb.Client, table string) *DynamoDBTable {
	return &DynamoDBTable{client: client, table: table}
}

func mapConditional(err error) error {
	if err == nil {
		return nil
	}
	var conditional *types.ConditionalCheckFailedException
	if errors.As(err, &conditional) {
		return ErrConditionalFailure
	}
	return err
}

// PutItem writes an item with the requested condition expression.
func (t *DynamoDBTable) PutItem(ctx context.Context, item map[string]any, opts PutOptions) error {
	input := &dynamodb.PutItemInput{
		TableName: aws.String(t.table),
		Item:      attributeMap(item),
	}
	switch {
	case opts.IfAbsent:
		input.ConditionExpression = aws.String("attribute_not_exists(pk)")
	case opts.ExpectedVersion != nil:
		input.ConditionExpression = aws.String("#v = :expected")
		input.ExpressionAttributeNames = map[string]string{"#v": "version"}
		input.ExpressionAttributeValues = map[string]types.AttributeValue{
			":expected": &types.AttributeValueMemberN{Value: strconv.Itoa(*opts.ExpectedVersion)},
		}
	}
	_, err := t.client.PutItem(ctx, input)
	return mapConditional(err)
}

// GetItem reads one item. A nil map means "not found".
func (t *DynamoDBTable) GetItem(ctx context.Context, pk, sk, projection string) (map[string]any, error) {
	input := &dynamodb.GetItemInput{
		TableName:      aws.String(t.table),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
			"sk": &types.AttributeValueMemberS{Value: sk},
		},
	}
	if projection != "" {
		input.ProjectionExpression = aws.String("#p")
		input.ExpressionAttributeNames = map[string]string{"#p": projection}
	}
	out, err := t.client.GetItem(ctx, input)
	if err != nil {
		return nil, err
	}
	if len(out.Item) == 0 {
		return nil, nil
	}
	if projection != "" {
		if value, ok := out.Item[projection]; ok {
			return map[string]any{projection: plainValue(value)}, nil
		}
		return nil, nil
	}
	return plainItem(out.Item), nil
}

// QueryByCustomer reads GSI-1 in reverse chronological order.
func (t *DynamoDBTable) QueryByCustomer(ctx context.Context, customerID string, status *domain.OrderStatus, limit int) ([]map[string]any, error) {
	input := &dynamodb.QueryInput{
		TableName:              aws.String(t.table),
		IndexName:              aws.String("gsi1"),
		KeyConditionExpression: aws.String("gsi1pk = :pk"),
		ScanIndexForward:       aws.Bool(false),
		Limit:                  aws.Int32(int32(limit)),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": &types.AttributeValueMemberS{Value: "CUSTOMER#" + customerID},
		},
	}
	if status != nil {
		input.FilterExpression = aws.String("#s = :status")
		input.ExpressionAttributeNames = map[string]string{"#s": "status"}
		input.ExpressionAttributeValues[":status"] = &types.AttributeValueMemberS{Value: string(*status)}
	}
	out, err := t.client.Query(ctx, input)
	if err != nil {
		return nil, err
	}
	return plainItems(out.Items), nil
}

// UpdateStatus applies a guarded status transition.
func (t *DynamoDBTable) UpdateStatus(ctx context.Context, pk, sk, newStatus, oldStatus, updatedAt string) error {
	_, err := t.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(t.table),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
			"sk": &types.AttributeValueMemberS{Value: sk},
		},
		UpdateExpression:    aws.String("SET #s = :new, updated_at = :ts, #v = #v + :one"),
		ConditionExpression: aws.String("#s = :old"),
		ExpressionAttributeNames: map[string]string{
			"#s": "status",
			"#v": "version",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":new": &types.AttributeValueMemberS{Value: newStatus},
			":old": &types.AttributeValueMemberS{Value: oldStatus},
			":ts":  &types.AttributeValueMemberS{Value: updatedAt},
			":one": &types.AttributeValueMemberN{Value: "1"},
		},
	})
	return mapConditional(err)
}

// ScanCreatedBetween paginates a filtered scan of one day.
func (t *DynamoDBTable) ScanCreatedBetween(ctx context.Context, start, end string) ([]map[string]any, error) {
	var rows []map[string]any
	input := &dynamodb.ScanInput{
		TableName:        aws.String(t.table),
		FilterExpression: aws.String("created_at BETWEEN :start AND :end"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":start": &types.AttributeValueMemberS{Value: start},
			":end":   &types.AttributeValueMemberS{Value: end},
		},
	}
	for {
		out, err := t.client.Scan(ctx, input)
		if err != nil {
			return nil, err
		}
		rows = append(rows, plainItems(out.Items)...)
		if len(out.LastEvaluatedKey) == 0 {
			return rows, nil
		}
		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// BatchPut writes items in groups of 25 and retries unprocessed keys.
func (t *DynamoDBTable) BatchPut(ctx context.Context, items []map[string]any) error {
	for start := 0; start < len(items); start += 25 {
		end := start + 25
		if end > len(items) {
			end = len(items)
		}
		requests := make([]types.WriteRequest, 0, end-start)
		for _, item := range items[start:end] {
			requests = append(requests, types.WriteRequest{PutRequest: &types.PutRequest{Item: attributeMap(item)}})
		}
		pending := map[string][]types.WriteRequest{t.table: requests}
		for attempt := 0; attempt < 4 && len(pending[t.table]) > 0; attempt++ {
			out, err := t.client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: pending})
			if err != nil {
				return err
			}
			pending = out.UnprocessedItems
			if len(pending[t.table]) > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Duration(20*(attempt+1)) * time.Millisecond):
				}
			}
		}
		if len(pending[t.table]) > 0 {
			return fmt.Errorf("dynamodb: %d writes still unprocessed after retries", len(pending[t.table]))
		}
	}
	return nil
}

// --- attribute value conversion -----------------------------------------

func attributeMap(item map[string]any) map[string]types.AttributeValue {
	out := make(map[string]types.AttributeValue, len(item))
	for key, value := range item {
		out[key] = attributeValue(value)
	}
	return out
}

func attributeValue(value any) types.AttributeValue {
	switch typed := value.(type) {
	case nil:
		return &types.AttributeValueMemberNULL{Value: true}
	case string:
		return &types.AttributeValueMemberS{Value: typed}
	case []byte:
		return &types.AttributeValueMemberS{Value: string(typed)}
	case bool:
		return &types.AttributeValueMemberBOOL{Value: typed}
	case int:
		return &types.AttributeValueMemberN{Value: strconv.Itoa(typed)}
	case int32:
		return &types.AttributeValueMemberN{Value: strconv.FormatInt(int64(typed), 10)}
	case int64:
		return &types.AttributeValueMemberN{Value: strconv.FormatInt(typed, 10)}
	case float64:
		return &types.AttributeValueMemberN{Value: strconv.FormatFloat(typed, 'f', -1, 64)}
	case []any:
		list := make([]types.AttributeValue, 0, len(typed))
		for _, entry := range typed {
			list = append(list, attributeValue(entry))
		}
		return &types.AttributeValueMemberL{Value: list}
	case []map[string]any:
		list := make([]types.AttributeValue, 0, len(typed))
		for _, entry := range typed {
			list = append(list, attributeValue(entry))
		}
		return &types.AttributeValueMemberL{Value: list}
	case map[string]any:
		return &types.AttributeValueMemberM{Value: attributeMap(typed)}
	default:
		return &types.AttributeValueMemberS{Value: conv.String(value)}
	}
}

func plainItems(items []map[string]types.AttributeValue) []map[string]any {
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		out = append(out, plainItem(item))
	}
	return out
}

func plainItem(item map[string]types.AttributeValue) map[string]any {
	out := make(map[string]any, len(item))
	for key, value := range item {
		out[key] = plainValue(value)
	}
	return out
}

func plainValue(value types.AttributeValue) any {
	switch typed := value.(type) {
	case *types.AttributeValueMemberS:
		return typed.Value
	case *types.AttributeValueMemberN:
		return typed.Value
	case *types.AttributeValueMemberBOOL:
		return typed.Value
	case *types.AttributeValueMemberNULL:
		return nil
	case *types.AttributeValueMemberL:
		out := make([]any, 0, len(typed.Value))
		for _, entry := range typed.Value {
			out = append(out, plainValue(entry))
		}
		return out
	case *types.AttributeValueMemberM:
		return plainItem(typed.Value)
	case *types.AttributeValueMemberSS:
		return typed.Value
	case *types.AttributeValueMemberNS:
		return typed.Value
	default:
		return nil
	}
}
