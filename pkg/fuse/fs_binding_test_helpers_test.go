package fuse

import (
	"context"

	"github.com/mem9-ai/drive9/pkg/mountcontrol"
)

func replaceFSBindingForTest(sw *mountViewSwitch, ctx context.Context, path, oldID, newID string) (map[string]string, error) {
	var selected map[string]string
	if oldID != "" {
		got, err := sw.fsBindings(ctx, &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: oldID})
		if err != nil {
			return nil, err
		}
		selected = got
	}
	if newID != "" {
		return sw.fsBindings(ctx, &mountcontrol.FSBindingUpdate{Path: path, FSID: newID})
	}
	return selected, nil
}

func requestReplaceFSBindingForTest(ctx context.Context, socket, point, path, oldID, newID string) error {
	if oldID != "" {
		if _, err := mountcontrol.RequestFSBindings(ctx, socket, point, &mountcontrol.FSBindingUpdate{Path: path, ExpectedFSID: oldID}); err != nil {
			return err
		}
	}
	if newID != "" {
		_, err := mountcontrol.RequestFSBindings(ctx, socket, point, &mountcontrol.FSBindingUpdate{Path: path, FSID: newID})
		return err
	}
	return nil
}
