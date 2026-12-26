package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/store"
)

// GetSyncBucketKeys returns the key names in a specific bucket of a vnode range.
// Used by the primary during bidirectional anti-entropy to discover keys the
// replica holds that the primary does not.
func (h *Handler) GetSyncBucketKeys(w http.ResponseWriter, req *http.Request) {
	vnodeParam := req.URL.Query().Get("vnode")
	bucketParam := req.URL.Query().Get("bucket")
	if vnodeParam == "" || bucketParam == "" {
		http.Error(w, "vnode and bucket params required", http.StatusBadRequest)
		return
	}
	parsedVnode, err := strconv.ParseUint(vnodeParam, 10, 32)
	if err != nil {
		http.Error(w, "invalid vnode param", http.StatusBadRequest)
		return
	}
	parsedBucket, err := strconv.Atoi(bucketParam)
	if err != nil || parsedBucket < 0 || parsedBucket >= merkle.BucketCount {
		http.Error(w, "invalid bucket param", http.StatusBadRequest)
		return
	}
	vnodeHash := uint32(parsedVnode)

	// Fast path: serve from the pre-maintained tree without a store scan.
	if h.syncTrees != nil {
		if keys, ok := h.syncTrees.BucketKeys(vnodeHash, parsedBucket); ok {
			writeBucketKeys(w, keys)
			return
		}
	}

	// Fallback: scan the store for keys in the vnode range and bucket.
	vr, ok := h.ring.GetVnodeRange(vnodeHash)
	if !ok {
		http.Error(w, "unknown vnode", http.StatusNotFound)
		return
	}
	hashes, err := h.store.KeyHashes()
	if err != nil {
		slog.Error("sync: bucket keys scan failed", "err", err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	var keys []string
	for key := range hashes {
		if vr.Contains(merkle.HashKey(key)) && merkle.BucketIndex(key) == parsedBucket {
			keys = append(keys, key)
		}
	}
	writeBucketKeys(w, keys)
}

// writeBucketKeys encodes a bucket-keys response, normalizing a nil slice to an
// empty array so the JSON is `[]` rather than `null`.
func writeBucketKeys(w http.ResponseWriter, keys []string) {
	if keys == nil {
		keys = []string{}
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncBucketKeysResponse{Keys: keys}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// PushSyncEntries applies a batch of entries sent by a primary node. The
// request body uses the same format as the SyncKeysResponse so the primary can
// reuse its existing serialization path.
func (h *Handler) PushSyncEntries(w http.ResponseWriter, req *http.Request) {
	var body SyncKeysResponse
	if !decodeBody(w, req, h.maxInternalBodyBytes, &body) {
		return
	}
	h.applyPeerEntries("sync push", body.Entries)
	w.WriteHeader(http.StatusNoContent)
}

// applyPeerEntries merges peer-supplied sibling sets into the local store
// through the normal vector clock path. source labels the log lines. An entry
// with an empty key is skipped and logged rather than failing the batch: the
// client API never accepts "", so only a bad peer sends one, and stored it
// would make every later flush fail (the sstable writer rejects empty keys).
func (h *Handler) applyPeerEntries(source string, entries map[string][]SyncSibling) {
	for key, sibs := range entries {
		if key == "" {
			slog.Warn(source+": skipping entries with an empty key", "count", len(sibs))
			continue
		}
		for _, sib := range sibs {
			v := store.VectorClockVersion{Clocks: sib.Clocks}
			var err error
			if sib.Deleted {
				err = h.store.DeleteWithAge(key, v, sib.TombTime())
			} else {
				err = h.store.Put(key, sib.Value, v)
			}
			if err != nil {
				slog.Error(source+": apply failed", "key", key, "err", err)
			}
		}
	}
}

// GetSyncState returns the root hash and per-bucket hashes for the requested
// vnode (?vnode=<endHash>). It serves from the pre-maintained Merkle tree when
// available, falling back to an on-the-fly scan of the local store. Both paths
// produce identical hashes (the tree and the scan share ComputeBucketHash /
// ComputeRootHash).
func (h *Handler) GetSyncState(w http.ResponseWriter, req *http.Request) {
	param := req.URL.Query().Get("vnode")
	if param == "" {
		http.Error(w, "vnode param required", http.StatusBadRequest)
		return
	}
	parsed, err := strconv.ParseUint(param, 10, 32)
	if err != nil {
		http.Error(w, "invalid vnode param", http.StatusBadRequest)
		return
	}
	vnodeHash := uint32(parsed)

	// Fast path: serve from the pre-maintained tree without a store scan.
	if h.syncTrees != nil {
		if root, buckets, ok := h.syncTrees.SyncState(vnodeHash); ok {
			writeSyncState(w, root, buckets)
			return
		}
	}

	// Fallback: recompute bucket hashes by scanning the local store.
	vr, ok := h.ring.GetVnodeRange(vnodeHash)
	if !ok {
		http.Error(w, "unknown vnode", http.StatusNotFound)
		return
	}
	hashes, err := h.store.KeyHashes()
	if err != nil {
		slog.Error("sync: state scan failed", "err", err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	buckets := make([]map[string]uint32, merkle.BucketCount)
	for i := range buckets {
		buckets[i] = make(map[string]uint32)
	}
	for key, hash := range hashes {
		if !vr.Contains(merkle.HashKey(key)) {
			continue
		}
		buckets[merkle.BucketIndex(key)][key] = hash
	}
	bucketHashes := make([]uint32, merkle.BucketCount)
	for i, entries := range buckets {
		bucketHashes[i] = merkle.ComputeBucketHash(entries)
	}
	writeSyncState(w, merkle.ComputeRootHash(bucketHashes), bucketHashes)
}

// writeSyncState encodes a sync-state response from a root and its bucket hashes.
func writeSyncState(w http.ResponseWriter, root uint32, buckets []uint32) {
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncStateResponse{Root: root, Buckets: buckets}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// GetSyncKeys returns the full entry (all siblings with vector clocks) for
// each requested key. Used by the anti-entropy loop to fetch entries from a
// divergent bucket so the caller can apply repairs via the normal write path.
func (h *Handler) GetSyncKeys(w http.ResponseWriter, req *http.Request) {
	var body SyncKeysRequest
	if !decodeBody(w, req, h.maxInternalBodyBytes, &body) {
		return
	}
	entries := make(map[string][]SyncSibling, len(body.Keys))
	for _, key := range body.Keys {
		entry, ok, err := h.store.Get(key)
		if err != nil {
			slog.Error("sync: keys read failed", "key", key, "err", err)
			continue
		}
		if !ok {
			continue
		}
		entries[key] = h.syncSiblings(key, entry)
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncKeysResponse{Entries: entries}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// syncSiblings converts entry to its wire form. A lone tombstone also carries
// the time it was first written (see SyncSibling.TombAt).
func (h *Handler) syncSiblings(key string, entry store.Entry) []SyncSibling {
	sibs := make([]SyncSibling, len(entry.Siblings))
	for i, sib := range entry.Siblings {
		sibs[i] = SyncSibling{Value: sib.Value, Deleted: sib.Deleted, Clocks: sib.Version.Clocks}
	}
	if len(sibs) == 1 && sibs[0].Deleted {
		if at, ok, err := h.store.TombstoneAge(key); err == nil && ok {
			sibs[0].TombAt = at.UnixNano()
		}
	}
	return sibs
}
