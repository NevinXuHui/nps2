package service

import "github.com/djylb/nps/lib/file"

// MutationResult separates persisted configuration from accepted runtime commands.
// A non-nil error may accompany a committed configuration or accepted commands.
type MutationResult struct {
	ConfigurationCommitted bool
	Revision               int64
	CommandIDs             []int64
}

func committedMutation(revision int64) MutationResult {
	return MutationResult{ConfigurationCommitted: true, Revision: revision}
}

func (result MutationResult) withCommand(id int64, err error) (MutationResult, error) {
	if err == nil {
		result.CommandIDs = append(result.CommandIDs, id)
	}
	return result, err
}

func (b Backend) QueueAllClientFlowResets() (MutationResult, error) {
	repo := b.Repository
	result := MutationResult{}
	var failure error
	repo.RangeClients(func(live *file.Client) bool {
		if live.Id <= 0 {
			return true
		}
		client, err := repo.GetClient(live.Id)
		if err != nil {
			failure = err
			return false
		}
		id, err := b.queueResourceCommand(b.clientCommandNode(client, ""), "reset_flow", "clients", client.Id)
		result, failure = result.withCommand(id, err)
		return failure == nil
	})
	if failure != nil {
		return result, failure
	}
	id, err := b.queueResourceCommand(b.ClusterNode(), "reset_flow", "global", 0)
	return result.withCommand(id, err)
}
