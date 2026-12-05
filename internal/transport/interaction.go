package transport

import (
	"context"
	"sync"
	"time"

	commonv1 "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	inboxv1 "github.com/99xiangqin/dating-shared/gen/dating/inbox/v1"
	interactionv1 "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	profilev1 "github.com/99xiangqin/dating-shared/gen/dating/profile/v1"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

func (g *Gateway) invoke(ctx context.Context, route Route, input *dynamicpb.Message, descriptor protoreflect.MessageDescriptor, userID string) (proto.Message, error) {
	if route.RPCMethod == interactionv1.InteractionService_Like_FullMethodName {
		targetUserID := input.Get(input.Descriptor().Fields().ByName("target_user_id")).String()
		if !validIdentifier(targetUserID) || targetUserID == userID {
			return nil, status.Error(codes.InvalidArgument, "invalid like target")
		}
		if _, err := g.getPublicProfile(ctx, targetUserID); err != nil {
			return nil, err
		}
	}

	var output proto.Message
	switch route.RPCMethod {
	case interactionv1.InteractionService_ListMatches_FullMethodName:
		output = &interactionv1.ListMatchesResponse{}
	case interactionv1.InteractionService_ListLikes_FullMethodName:
		output = &interactionv1.ListLikesResponse{}
	case inboxv1.InboxService_ListConversations_FullMethodName:
		output = &inboxv1.ListConversationsResponse{}
	default:
		output = dynamicpb.NewMessage(descriptor)
	}
	var callOptions []grpc.CallOption
	if route.RPCMethod == interactionv1.InteractionService_SendMessage_FullMethodName {
		callOptions = append(callOptions, zrpc.WithCallTimeout(9*time.Second))
	}
	if err := g.Backends[route.Domain].Invoke(ctx, route.RPCMethod, input, output, callOptions...); err != nil {
		return nil, err
	}

	var peers []*commonv1.PublicProfile
	switch response := output.(type) {
	case *interactionv1.ListMatchesResponse:
		for _, match := range response.GetMatches() {
			peers = append(peers, match.GetPeer())
		}
	case *interactionv1.ListLikesResponse:
		for _, like := range response.GetLikes() {
			peers = append(peers, like.GetPeer())
		}
	case *inboxv1.ListConversationsResponse:
		for _, conversation := range response.GetConversations() {
			peers = append(peers, conversation.GetPeer())
		}
	}
	if len(peers) > 0 {
		g.enrichPeerProfiles(ctx, peers)
	}
	return output, nil
}

func (g *Gateway) getPublicProfile(ctx context.Context, userID string) (*commonv1.PublicProfile, error) {
	connection := g.Backends["profile"]
	if connection == nil {
		return nil, status.Error(codes.Unavailable, "profile backend unavailable")
	}
	response, err := profilev1.NewProfileServiceClient(connection).GetProfile(ctx, &profilev1.GetProfileRequest{UserId: userID})
	if err != nil {
		return nil, err
	}
	profile := response.GetProfile()
	if profile.GetUserId() != userID {
		return nil, status.Error(codes.NotFound, "public profile not found")
	}
	return profile, nil
}

func (g *Gateway) enrichPeerProfiles(ctx context.Context, peers []*commonv1.PublicProfile) {
	// 资料服务短暂不可用时，会话仍可通过用户 ID 打开。
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var workers sync.WaitGroup
	const maxWorkers = 8
	for start := range min(maxWorkers, len(peers)) {
		workers.Go(func() {
			for i := start; i < len(peers) && ctx.Err() == nil; i += maxWorkers {
				peer := peers[i]
				if peer.GetUserId() == "" {
					continue
				}
				if profile, err := g.getPublicProfile(ctx, peer.GetUserId()); err == nil {
					proto.Reset(peer)
					proto.Merge(peer, profile)
				}
			}
		})
	}
	workers.Wait()
}
