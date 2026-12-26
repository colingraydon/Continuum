package ring

// Without returns a copy of the ring with the node id removed: the placement
// every peer will compute once that node leaves, or the placement peers used
// before it joined. The copy keeps each remaining node's vnode count, zone,
// DC and the per-DC replica targets, but not the health filter or update
// callback, so replica walks on it are pure placement. Callers that ask many
// questions of the same departure build the copy once and reuse it.
func (r *Ring) Without(id string) *Ring {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := NewRing(r.replicas)
	if len(r.dcFactors) > 0 {
		out.SetDCReplication(r.dcFactors)
	}
	for nid, n := range r.nodes {
		if nid == id {
			continue
		}
		out.AddZonedNodeDC(n.ID, n.Address, n.DC, n.Zone, r.weightFor(nid))
	}
	return out
}

// weightFor recovers the weight that gives node id its current vnode count,
// so re-adding it to another ring reproduces the same vnodes. Must be called
// with r.mu held.
func (r *Ring) weightFor(id string) float64 {
	if r.replicas <= 0 {
		return 1.0
	}
	return float64(r.vnodeCounts[id]) / float64(r.replicas)
}
