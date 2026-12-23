package mesh

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/tenequm/amesh/internal/codex"
	"github.com/tenequm/amesh/internal/contract"
	"github.com/tenequm/amesh/internal/envelope"
	"github.com/tenequm/amesh/internal/hub"
	"github.com/tenequm/amesh/internal/mcpserver"
	"github.com/tenequm/amesh/internal/registry"
	"github.com/tenequm/amesh/internal/relay"
)

const label = "[a-z0-9][a-z0-9._-]{0,39}"

// defaultHopLimit bounds same-machine conversations until the hub has supplied its own limit.
const defaultHopLimit = 20

var address = regexp.MustCompile("^" + label + "(@" + label + "(:[a-z0-9][a-z0-9-]{0,15})?)?$")

var nonLabel = regexp.MustCompile("[^a-z0-9._-]+")

const maxLabel = 40

func addressLabel(part string) string {
	part = strings.Trim(nonLabel.ReplaceAllString(strings.ToLower(part), "-"), "._-")
	if part == "" {
		return "session"
	}
	return part[:min(maxLabel, len(part))]
}

func normalizeAddress(input string) string {
	if utf8.RuneCountInString(input) > 100 {
		return ""
	}
	name, session, qualified := strings.Cut(strings.ToLower(input), "@")
	project, machine, hasMachine := strings.Cut(session, ":")
	if name == "" || strings.Contains(name, ":") || strings.Contains(session, "@") || qualified && project == "" {
		return ""
	}
	to := addressLabel(name)
	if qualified {
		to += "@" + addressLabel(project)
	}
	if hasMachine {
		to += ":" + machine
	}
	return to
}

func value[T ~string](s *T) T {
	if s == nil {
		return ""
	}
	return *s
}

func optional[T ~string](s T) *T {
	if s == "" {
		return nil
	}
	return &s
}

func (b *Backend) connectivity(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil {
		b.offlineSince = time.Time{}
	} else if b.offlineSince.IsZero() {
		b.offlineSince = time.Now()
	}
}

func (b *Backend) directory(ctx context.Context) ([]contract.Peer, []contract.MachineOffer) {
	b.mu.RLock()
	cached := slices.Clone(b.peers)
	revision := b.directoryVersion
	synchronized := b.synchronized
	b.mu.RUnlock()
	if !b.SpawnEnabled() && (synchronized || len(cached) > 0) {
		return cached, nil
	}
	res, err := b.client.Peers(ctx)
	b.connectivity(err)
	b.mu.Lock()
	defer b.mu.Unlock()
	if err == nil && revision == b.directoryVersion && !synchronized {
		b.peers = res.Peers
		b.directoryVersion++
	}
	if err == nil && res.Machines != nil {
		return slices.Clone(b.peers), *res.Machines
	}
	return slices.Clone(b.peers), nil
}

func haltReason(err error) string {
	reason := err.Error()
	if h, ok := errors.AsType[*hub.HTTPError](err); ok && h.Body.Message != "" {
		reason = h.Body.Message
		if h.Body.Error == contract.ErrorCodeMachineRevoked {
			reason = "this machine was removed from the mesh."
		}
	}
	return "amesh on this machine is not connected to the hub: " + reason
}

func (b *Backend) reachablePeers(ctx context.Context, caller, machine string, cached []contract.Peer) []contract.Peer {
	b.mu.RLock()
	members := maps.Clone(b.members)
	b.mu.RUnlock()
	locals := make(map[string]contract.Peer)
	for key, m := range members {
		if !m.hosted || m.address == "" || key == caller {
			continue
		}
		s, live, err := b.targetSession(ctx, key)
		if err != nil || !live {
			continue
		}
		_, qualified, _ := strings.Cut(m.address, "@")
		project, host, hasHost := strings.Cut(qualified, ":")
		if !hasHost {
			host = machine
		}
		kind := contract.KindSession
		if s.Codex {
			kind = contract.KindCodex
		}
		if s.Agy {
			kind = contract.KindAgy
		}
		var by *string
		if a, ok := b.agent(key); ok {
			by = &a.Launcher.Peer
		}
		locals[m.address] = contract.Peer{SpawnedBy: by, Address: m.address, Kind: kind, Machine: &host, Project: &project, Status: status(s)}
	}
	peers := make([]contract.Peer, 0, len(cached)+len(locals))
	for _, p := range cached {
		if p.Kind != contract.KindAgent && value(p.Machine) == machine {
			if local, ok := locals[p.Address]; ok {
				local.LastSeen = p.LastSeen
				peers = append(peers, local)
				delete(locals, p.Address)
			}
		} else {
			peers = append(peers, p)
		}
	}
	for _, addr := range slices.Sorted(maps.Keys(locals)) {
		peers = append(peers, locals[addr])
	}
	return peers
}

func (b *Backend) machineName(conn contract.HelloResponse) string {
	if conn.Machine.Name != "" {
		return conn.Machine.Name
	}
	return cmp.Or(b.cfg.MachineName, "local")
}

func (b *Backend) ListPeers(ctx context.Context, s registry.Session, filter string, projects bool) (mcpserver.Directory, error) {
	s = b.boundSession(s)
	conn, halt := b.client.Connection()
	machine := b.machineName(conn)
	m, _ := b.member(s.MeshKey())
	name := m.address
	if name == "" {
		name = s.Name + "@" + s.Project + ":" + machine
	}
	out := mcpserver.Directory{You: mcpserver.Identity{Name: name, Project: s.Project, Machine: machine}, Peers: []mcpserver.Peer{}}
	project, host, _ := strings.Cut(strings.TrimPrefix(filter, "@"), ":")
	cached, machines := b.directory(ctx)
	if b.SpawnEnabled() {
		list := []contract.McpListPeersResultMachinesItem{}
		add := func(name string, status contract.MachineOfferStatus, names []string, clients *[]contract.SpawnClient) {
			row := contract.McpListPeersResultMachinesItem{Name: name, Status: contract.McpListPeersResultMachinesItemStatus(status)}
			row.Clients = &[]string{"claude"}
			if clients != nil {
				supported := make([]string, len(*clients))
				for i, c := range *clients {
					supported[i] = string(c)
				}
				row.Clients = &supported
			}
			if projects {
				row.Projects = &names
			}
			list = append(list, row)
		}
		offer := b.offer()
		add(machine, "online", offer.Projects, offer.Clients)
		for _, other := range machines {
			if other.Name != machine {
				add(other.Name, other.Status, other.Projects, other.Clients)
			}
		}
		out.Machines = &list
	}
	for _, p := range b.reachablePeers(ctx, s.MeshKey(), machine, cached) {
		if filter != "" && (value(p.Project) != project || host != "" && value(p.Machine) != host) {
			continue
		}
		row := mcpserver.Peer{SpawnedBy: p.SpawnedBy, Name: p.Address, Kind: p.Kind, Machine: p.Machine, Project: p.Project, Status: p.Status}
		if p.LastSeen != nil {
			stamp := time.UnixMilli(*p.LastSeen).UTC().Format(time.RFC3339)
			row.LastSeen = &stamp
		}
		out.Peers = append(out.Peers, row)
	}
	b.mu.RLock()
	since := b.offlineSince
	b.mu.RUnlock()
	if errors.Is(halt, hub.ErrNoHub) {
		return out, nil
	}
	if halt != nil {
		out.Stale = new(haltReason(halt))
	} else if !since.IsZero() {
		out.Stale = new("The hub has been unreachable since " + since.UTC().Format("15:04") + " UTC; statuses may be old.")
	}
	return out, nil
}

func refused(reason string, known []string) mcpserver.SendResult {
	if known == nil {
		known = []string{}
	}
	return mcpserver.SendResult{Reason: &reason, Known: &known}
}

func matches(input, full string) bool {
	base, _, qualified := strings.Cut(full, ":")
	return input == full || qualified && input == base
}

func (b *Backend) reregister(ctx context.Context, key string) error {
	b.presence.Lock()
	defer b.presence.Unlock()
	s, live, err := b.targetSession(ctx, key)
	if err != nil {
		return err
	}
	if !live {
		return errors.New("session is no longer a mesh member")
	}
	return b.register(ctx, key, registration(s))
}

func unknownSession(err error) bool {
	h, ok := errors.AsType[*hub.HTTPError](err)
	return ok && h.Status == 404 && h.Body.Error == contract.ErrorCodeUnknownSession
}

func (b *Backend) localTarget(to string) (member, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, m := range b.members {
		if m.hosted && m.address != "" && matches(to, m.address) {
			return m, true
		}
	}
	return member{}, false
}

func (b *Backend) liveSession(ctx context.Context, key string) (registry.Session, bool, error) {
	s, available, err := b.targetSession(ctx, key)
	return s, available && !viaT3(s) && (s.LaunchSession == "" || s.SocketPath != "" || s.Threaded()), err
}

func viaT3(s registry.Session) bool { return s.T3ThreadID != "" && s.SocketPath == "" }

func (b *Backend) targetSession(ctx context.Context, key string) (registry.Session, bool, error) {
	m, ok := b.member(key)
	if !ok {
		return registry.Session{}, false, nil
	}
	if m.session.Threaded() && m.session.LaunchSession != "" {
		return m.session, true, nil
	}
	if m.session.Codex && m.session.T3ThreadID != "" && m.pipes == 0 {
		return m.session, m.withinIdleTTL() && b.eligible(m.session), nil
	}
	s, err := b.sessions.Resolve(ctx, m.session.PID)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return registry.Session{}, false, err
	}
	if err == nil && s.Key == m.session.Key {
		s = m.bindProcess(s)
		return s, s.MeshKey() == key && b.eligible(s), nil
	}
	if (m.session.LaunchSession != "" || m.session.T3ThreadID != "" && m.withinIdleTTL()) && b.eligible(m.session) {
		m.markIdle()
		return m.session, true, nil
	}
	return registry.Session{}, false, nil
}

func (b *Backend) sendLocal(ctx context.Context, s registry.Session, target member, senderAddress, message string, hopLimit int64) (mcpserver.SendResult, error) {
	return b.sendLocalID(ctx, s, target, senderAddress, message, hopLimit, uuid.NewString())
}

func (b *Backend) sendLocalID(ctx context.Context, s registry.Session, target member, senderAddress, message string, hopLimit int64, id string) (mcpserver.SendResult, error) {
	receiver, ok, err := b.targetSession(ctx, target.session.MeshKey())
	if err != nil {
		return mcpserver.SendResult{}, err
	}
	if !ok {
		return refused(target.address+" is not running anymore.", nil), nil
	}
	pair := [2]string{s.MeshKey(), target.session.MeshKey()}
	slices.Sort(pair[:])
	// Reserve the hop before writing so concurrent sends on one pair cannot pass the limit together.
	b.mu.Lock()
	hops := b.localHops[pair]
	if hops < hopLimit {
		b.localHops[pair]++
	}
	b.mu.Unlock()
	if hops >= hopLimit {
		return refused(fmt.Sprintf("Conversation paused after %d messages. A human turn resets the limit.", hops), nil), nil
	}
	from := envelope.Address(s.SocketPath)
	if s.Threaded() {
		from, err = b.nativeThreadAddress(s)
	}
	d := relay.Delivery{ID: id, Inbox: receiver.SocketPath, ReplyAddress: senderAddress, Message: envelope.Message{From: from, FromName: s.Name, FromMode: s.FromMode, Body: message}}
	if s.Threaded() || receiver.Threaded() {
		d.ReplyTo = id
		if !receiver.Codex || receiver.LaunchSession == "" {
			b.linkReply(d, receiver.MeshKey(), s.MeshKey(), receiver.Codex && ctx.Value(fallbackReply{}) == nil)
		}
	}
	queued := false
	switch {
	case err != nil:
		slog.Warn("message delivery failed", "to", target.address, "error", err)
	case receiver.LaunchSession != "":
		queued, err = b.deliverAgent(ctx, receiver, d, s.MeshKey())
	case receiver.Threaded() || viaT3(receiver):
		queued, err = b.writeThread(ctx, receiver, d)
	default:
		if err = b.relays.Write(ctx, d); err != nil {
			slog.Warn("message delivery failed", "to", target.address, "error", err)
		}
	}
	note := "Sent. A reply, if any, arrives later as a message from " + target.address + "."
	switch {
	case errors.Is(err, codex.ErrUnconfirmed):
		// A resend could queue a second turn after an unconfirmed submission.
		note = "Delivery to " + target.address + " was not confirmed, but it may still arrive. Do not resend it."
	case err != nil:
		b.mu.Lock()
		delete(b.links, id)
		if b.localHops[pair] > 0 {
			b.localHops[pair]--
		}
		b.mu.Unlock()
		if viaT3(receiver) {
			return refused("Could not queue a turn for "+target.address+": "+err.Error(), nil), nil
		}
		return refused("The message could not be written to "+target.address+".", nil), nil
	case queued && receiver.Threaded() && receiver.LaunchSession != "":
		note = "Sent to " + target.address + ". It joins the running turn, or starts one if the agent is idle."
	case queued && receiver.Agy && !viaT3(receiver):
		note = "Queued for " + target.address + ". It arrives with the next model call of that session."
	case queued:
		note = "Queued for the next idle turn of " + target.address + "."
	}
	return mcpserver.SendResult{Accepted: true, ID: &id, To: &target.address, Note: &note}, nil
}

func (b *Backend) SendMessage(ctx context.Context, s registry.Session, args mcpserver.SendArgs) (mcpserver.SendResult, error) {
	s = b.boundSession(s)
	conn, halt := b.client.Connection()
	if halt != nil && !errors.Is(halt, hub.ErrNoHub) {
		return refused(haltReason(halt), nil), nil
	}
	key := s.MeshKey()
	m, ok := b.member(key)
	if !ok {
		return refused("This session is not a mesh member.", nil), nil
	}
	to := normalizeAddress(args.To)
	text := strings.TrimSpace(args.Message)
	switch {
	case !address.MatchString(to) || matches(to, m.address):
		return refused("Choose a peer address other than this session.", nil), nil
	case text == "":
		return refused("Enter a message.", nil), nil
	case strings.HasPrefix(text, "/"):
		return refused("Slash commands cannot be sent.", nil), nil
	case int64(len(args.Message)) > conn.Limits.MaxTextBytes:
		limit := fmt.Sprintf("%d bytes", conn.Limits.MaxTextBytes)
		if conn.Limits.MaxTextBytes%1024 == 0 {
			limit = fmt.Sprintf("%d KiB", conn.Limits.MaxTextBytes/1024)
		}
		return refused("The message is longer than "+limit+". Shorten it or split it.", nil), nil
	}
	if link, linked := b.reply(ctx, s, args); linked {
		if link.sender != "" {
			target, ok := b.member(link.sender)
			if !ok {
				return refused("The session that sent this message has ended.", nil), nil
			}
			return b.sendLocal(ctx, s, target, m.address, args.Message, cmp.Or(conn.Limits.HopLimit, defaultHopLimit))
		}
		args.ReplyTo = &link.endpoint
	}
	if target, found := b.localTarget(to); found {
		return b.sendLocal(ctx, s, target, m.address, args.Message, cmp.Or(conn.Limits.HopLimit, defaultHopLimit))
	}
	if halt != nil {
		return refused(haltReason(halt), nil), nil
	}
	id := uuid.NewString()
	req := contract.SendRequest{ID: id, From: contract.SendRequestFrom{Session: key}, Text: args.Message, FromMode: optional(s.FromMode), Origin: contract.SendRequestOriginUnknown}
	if ep, ok := b.endpoint(value(args.ReplyTo)); ok && slices.Contains(ep.parties, key) && matches(to, ep.ref.Peer) {
		req.To = contract.SendRequestTo{Endpoint: &ep.ref.ID}
		res, err := b.client.SendReply(ctx, req, ep.ref)
		return b.sendResult(id, ep.ref.Peer, res, err, nil), nil
	}
	b.mu.RLock()
	check := b.synchronized
	cached := slices.Clone(b.peers)
	b.mu.RUnlock()
	machine := b.machineName(conn)
	knownPeers := func() []string {
		peers := b.reachablePeers(ctx, s.MeshKey(), machine, cached)
		known := make([]string, 0, len(peers))
		for _, p := range peers {
			known = append(known, p.Address)
		}
		return known
	}
	if strings.HasSuffix(to, ":"+machine) || check && !slices.ContainsFunc(cached, func(p contract.Peer) bool { return p.Address == to }) {
		return refused(fmt.Sprintf("No peer named %q.", to), knownPeers()), nil
	}
	req.To = contract.SendRequestTo{Address: &to}
	res, err := b.client.Send(ctx, req)
	return b.sendResult(id, to, res, err, knownPeers), nil
}

func (b *Backend) sendResult(id, to string, res contract.SendResponse, err error, knownPeers func() []string) mcpserver.SendResult {
	out := mcpserver.SendResult{Accepted: true, ID: &id, To: &to}
	if errors.Is(err, hub.ErrQueued) {
		out.Note = new("Sent from this machine. It reaches the hub as soon as the connection is back, within 24 hours.")
		if h, ok := errors.AsType[*hub.HTTPError](err); ok && h.Status == 429 {
			out.Note = new("Sending is paced. This machine will retry automatically.")
		}
		return out
	}
	if err != nil {
		if _, halt := b.client.Connection(); halt != nil {
			return refused(haltReason(halt), nil)
		}
		if h, ok := errors.AsType[*hub.HTTPError](err); ok {
			var options []string
			if h.Body.Error == contract.ErrorCodeNotFound && knownPeers != nil {
				options = knownPeers()
			} else if h.Body.Candidates != nil {
				options = *h.Body.Candidates
			}
			return refused(h.Body.Message, options)
		}
		return refused("The message could not be queued on this machine.", nil)
	}
	out.To = &res.Message.To.Address
	out.Note = new("Sent. A reply, if any, arrives later as a message from " + res.Message.To.Address + ".")
	if res.Message.To.Status == contract.PeerStatusOffline {
		out.Note = new(res.Message.To.Address + " is offline. The message waits up to 24 hours and is delivered when it is back.")
	}
	return out
}
