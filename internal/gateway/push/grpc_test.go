package push

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/bezbayana777/trip_go/internal/generated/push/v1"
)

func TestGRPCPush(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			mock := NewMockPushServiceClient(gomock.NewController(t))
			driver, id := uuid.New(), uuid.New()
			mock.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *pb.SendPushRequest, _ ...grpc.CallOption) (*pb.SendPushResponse, error) {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Positive(t, time.Until(deadline))
				require.LessOrEqual(t, time.Until(deadline), time.Second)
				require.Equal(t, driver.String(), req.RecipientId)
				require.Equal(t, id.String(), req.Data["trip_id"])
				require.Equal(t, pb.PushKind_PUSH_KIND_REQUEST_POSITION, req.Kind)
				_, err := uuid.Parse(req.RequestId)
				require.NoError(t, err)
				return &pb.SendPushResponse{}, status.Error(code, "test response")
			})
			client := &GRPCClient{client: mock, timeout: time.Second}
			err := client.RequestPosition(context.Background(), driver, id)
			require.Equal(t, code, status.Code(err))
		})
	}
}
