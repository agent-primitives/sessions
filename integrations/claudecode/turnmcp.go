package claudecode

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Bounds on a turn's MCP servers from Start.Config (spec WIRE-17) and on Config.MCPAuthToken.
const (
	maxTurnMCPServers = 32
	maxTurnMCPID      = 32
	maxTurnMCPURL     = 1024
	maxMCPAuthToken   = 4096
)

// Refusals of a turn's "mcp" member. Their text is fixed: it never carries an id, a URL or the
// placeholder. errTurnMCP is wrapped with the reason.
var (
	errTurnMCPOff = errors.New("claudecode: Start.Config has an mcp member but this harness does not allow per-turn MCP servers (AllowTurnMCP)")
	errTurnMCP    = errors.New("claudecode: invalid per-turn MCP servers in Start.Config")
)

// errMCPConfigWrite refuses a turn whose MCP config file cannot be written, including when the
// temp directory New checked no longer has its path or is now inside the work dir (checkMCPDir).
// Its text is fixed; the cause, which names the temp directory and file, is logged instead.
var errMCPConfigWrite = errors.New("claudecode: cannot write the turn's MCP config file")

// errWorkDirReplaced refuses a turn with MCP servers whose work dir was replaced or removed, so it
// is no longer the directory New checked (checkWorkDir). Its text is fixed; the work dir and the
// cause are logged instead.
var errWorkDirReplaced = errors.New(
	"claudecode: the work dir was replaced or removed after the harness started")

// claudeReservedIDs are the DNS-1123 labels Claude Code 2.1.306 reserves as MCP server names when
// a name is compared as is, and claudeReservedLoose the names it reserves after lowercasing the
// name and dropping everything but letters and digits (looseName): it compares Claude_Pages and
// Claude_Docs that way, so claude-pages, claudepages and claude-docs are reserved too. Every other
// reserved name in 2.1.306 is compared as is. Its --mcp-config loader skips a server with a
// reserved name with only a warning, so claude would start without it, or refuses the name
// outright. The loose names, widgets and remote-browser are reserved only when claude runs hosted
// (CLAUDE_CODE_REMOTE in its environment). claudeReserved refuses every name in both sets whatever
// the environment, so no environment the operator passes to claude makes it skip a server for its
// name. A later Claude Code can reserve more names: the harness then logs the server as
// not_reported (logMCP).
var claudeReservedIDs = map[string]bool{
	"ccr-email":          true,
	"claude-code-remote": true,
	"claude-device":      true,
	"claude-in-chrome":   true,
	"computer-use":       true,
	"constructor":        true,
	"hearthbot":          true,
	"prototype":          true,
	"remote-browser":     true,
	"remote-devices":     true,
	"webagent":           true,
	"widgets":            true,
	"workspace":          true,
}

// claudeReservedLoose holds the looseName form of each name Claude Code 2.1.306 reserves by a
// loose match (see claudeReservedIDs).
var claudeReservedLoose = map[string]bool{
	"claudedocs":  true, // Claude_Docs
	"claudepages": true, // Claude_Pages
}

// claudeReserved reports whether Claude Code 2.1.306 reserves id as a server name, compared as is
// (claudeReservedIDs) or in its looseName form (claudeReservedLoose).
func claudeReserved(id string) bool {
	return claudeReservedIDs[id] || claudeReservedLoose[looseName(id)]
}

// looseName returns s lowercased with every byte but an ASCII letter or digit dropped, the form in
// which Claude Code compares a server name with Claude_Pages and Claude_Docs. It differs from
// Claude Code's only for non-ASCII input, which no DNS-1123 label holds.
func looseName(s string) string {
	b := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case 'a' <= c && c <= 'z', '0' <= c && c <= '9':
			b = append(b, c)
		case 'A' <= c && c <= 'Z':
			b = append(b, c+('a'-'A'))
		}
	}
	return string(b)
}

// mcpServer is one validated entry of a turn's "mcp" member.
type mcpServer struct {
	id  string // a DNS-1123 label of at most 32 bytes, unique in the turn, not claudeReserved
	url string // https on port 443, no userinfo, query, fragment or '$'
}

// turnConfig reads the members of a turn's Start.Config this harness uses: "env" (turnEnvFrom)
// and "mcp" (turnMCPFrom). It returns the claude process's environment for the turn and the MCP
// servers it asks for, none when it has no "mcp" member.
//
// The two members are gated independently. A Config that is not a JSON object has no "mcp"
// member, so the "mcp" rules never refuse it: it refuses the turn only when TurnEnvAllowlist is
// set, as before, and otherwise runs the turn as before, whether AllowTurnMCP is set or not. A
// JSON object with an "mcp" member refuses the turn without AllowTurnMCP (errTurnMCPOff), rather
// than run it without the servers it asks for, and is validated with it. The "mcp" refusals come
// before any "env" refusal, so the same Config always gets the same error.
//
// The "mcp" member is found with jsonMemberDeep, which allocates nothing per member, so a turn
// pays for decoding every member into a map only when TurnEnvAllowlist is set. jsonMemberDeep has
// no depth limit, unlike json.Unmarshal, which refuses a JSON object nested more than 10000 levels
// deep: that does not show it has no "mcp" member, so such a Config is still read for one. Its
// "env" member is not read: TurnEnvAllowlist refuses such a Config, as before, with an error that
// says it is nested too deeply to read.
func (h *Harness) turnConfig(config []byte) ([]string, []mcpServer, error) {
	if len(config) == 0 {
		return h.env, nil, nil
	}
	rawMCP, hasMCP, isObject := jsonMemberDeep(config, "mcp")
	var servers []mcpServer
	if hasMCP {
		if !h.cfg.AllowTurnMCP {
			return nil, nil, errTurnMCPOff
		}
		var err error
		if servers, err = turnMCPFrom(rawMCP); err != nil {
			return nil, nil, err
		}
	}
	if h.turnEnv == nil {
		return h.env, servers, nil
	}
	// A map, not a struct: encoding/json matches struct field names case-insensitively, and only
	// "env" and "mcp" exactly are this harness's members. With a duplicate member, the last one
	// is used.
	var members map[string]json.RawMessage
	if err := json.Unmarshal(config, &members); err != nil || members == nil {
		if isObject {
			return nil, nil, fmt.Errorf("%w: Config is a JSON object nested too deeply to read", errTurnEnv)
		}
		return nil, nil, fmt.Errorf("%w: Config is not a JSON object", errTurnEnv)
	}
	env, err := h.turnEnvFrom(members)
	if err != nil {
		return nil, nil, err
	}
	return env, servers, nil
}

// jsonMemberDeep returns the value of the member named name of raw, as json.Unmarshal decodes raw
// into a map[string]json.RawMessage but with no depth limit: the last value of a repeated name,
// and none when raw is not a single JSON object. object reports whether raw is a single JSON
// object. json.Unmarshal refuses a value nested more than 10000 levels deep, which RFC 8259
// allows, but that does not show raw has no such member. name must be ASCII (jsonNameIs).
//
// It checks raw with jsonWalker, which allocates a byte per open array or object and nothing per
// value, and compares each member name with name without decoding it, so it allocates nothing per
// member either. The value returned is a slice of raw.
func jsonMemberDeep(raw []byte, name string) (value json.RawMessage, found, object bool) {
	w := jsonWalker{raw: raw}
	w.space()
	if !w.next('{') {
		return nil, false, false
	}
	w.space()
	if !w.next('}') {
		for {
			key, ok := w.key()
			if !ok {
				return nil, false, false
			}
			w.space()
			start := w.i
			if !w.value() {
				return nil, false, false
			}
			if jsonNameIs(key, name) {
				value, found = raw[start:w.i], true
			}
			w.space()
			if w.next('}') {
				break
			}
			if !w.next(',') {
				return nil, false, false
			}
		}
	}
	w.space()
	if w.i != len(raw) {
		return nil, false, false
	}
	return value, found, true
}

// jsonNameIs reports whether key, a valid JSON string, decodes to name, which must be ASCII. It
// decodes nothing and allocates nothing. Every byte of key from 0x80 up, and every \u escape of a
// code point from 0x80 up, decodes to a non-ASCII character, an invalid byte or unpaired surrogate
// to U+FFFD as encoding/json does, so none matches a byte of name.
func jsonNameIs(key []byte, name string) bool {
	s, n := key[1:len(key)-1], 0
	for i := 0; i < len(s); i, n = i+1, n+1 {
		c := s[i]
		if c == '\\' {
			i++
			switch s[i] {
			case 'b':
				c = '\b'
			case 'f':
				c = '\f'
			case 'n':
				c = '\n'
			case 'r':
				c = '\r'
			case 't':
				c = '\t'
			case 'u':
				r, _ := uEscape(s[i-1:])
				if r >= 0x80 {
					return false
				}
				c, i = byte(r), i+4
			default: // '"', '\\' or '/'
				c = s[i]
			}
		}
		if c >= 0x80 || n == len(name) || name[n] != c {
			return false
		}
	}
	return n == len(name)
}

// maxJSONDepth is how deep encoding/json nests: it refuses a value nested deeper.
const maxJSONDepth = 10000

// jsonWalker checks JSON text as json.Valid does: it tracks open arrays and objects in stack, a
// byte each, and allocates nothing else. With maxDepth 0, value has no depth limit; otherwise it
// refuses a value with an array or object nested more than maxDepth levels deep, counting the
// value itself, as encoding/json refuses one past maxJSONDepth.
type jsonWalker struct {
	raw      []byte
	i        int
	stack    []byte // '{' or '[' for each open object or array
	maxDepth int    // 0: no limit
}

// space moves past whitespace.
func (w *jsonWalker) space() {
	for w.i < len(w.raw) && strings.IndexByte(" \t\r\n", w.raw[w.i]) >= 0 {
		w.i++
	}
}

// next moves past c if it is the next byte.
func (w *jsonWalker) next(c byte) bool {
	if w.i < len(w.raw) && w.raw[w.i] == c {
		w.i++
		return true
	}
	return false
}

// key checks a member name, then whitespace and a ':', and returns the name as it is in raw.
func (w *jsonWalker) key() ([]byte, bool) {
	w.space()
	start := w.i
	if w.i == len(w.raw) || w.raw[w.i] != '"' || !w.scalar() {
		return nil, false
	}
	key := w.raw[start:w.i]
	w.space()
	return key, w.next(':')
}

// scalar checks the string, number or literal at w.i, by RFC 8259's grammar, and moves past it.
// What follows it is the caller's to check, so "01" and "truex" fail there.
func (w *jsonWalker) scalar() bool {
	r, i := w.raw, w.i
	switch {
	case i == len(r):
		return false
	case r[i] == '"':
		for i++; ; i++ {
			if i == len(r) || r[i] < ' ' {
				return false
			}
			if r[i] == '"' {
				break
			}
			if r[i] != '\\' {
				continue
			}
			if i++; i == len(r) {
				return false
			}
			switch r[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				if len(r)-i <= 4 || !isHex(r[i+1]) || !isHex(r[i+2]) || !isHex(r[i+3]) || !isHex(r[i+4]) {
					return false
				}
				i += 4
			default:
				return false
			}
		}
		i++
	case r[i] == '-' || '0' <= r[i] && r[i] <= '9':
		if r[i] == '-' {
			i++
		}
		switch {
		case i < len(r) && r[i] == '0':
			i++
		case i < len(r) && '1' <= r[i] && r[i] <= '9':
			i = digits(r, i)
		default:
			return false
		}
		if i < len(r) && r[i] == '.' {
			if i = digits(r, i+1); r[i-1] == '.' {
				return false
			}
		}
		if i < len(r) && (r[i] == 'e' || r[i] == 'E') {
			if i++; i < len(r) && (r[i] == '+' || r[i] == '-') {
				i++
			}
			j := digits(r, i)
			if j == i {
				return false
			}
			i = j
		}
	case len(r)-i >= 4 && (string(r[i:i+4]) == "true" || string(r[i:i+4]) == "null"):
		i += 4
	case len(r)-i >= 5 && string(r[i:i+5]) == "false":
		i += 5
	default:
		return false
	}
	w.i = i
	return true
}

// digits returns the index of the first byte of r from i that is not an ASCII digit.
func digits(r []byte, i int) int {
	for i < len(r) && '0' <= r[i] && r[i] <= '9' {
		i++
	}
	return i
}

// value checks the value at w.i, of any depth up to w.maxDepth, and moves past it.
func (w *jsonWalker) value() bool {
	base := len(w.stack)
	for {
		// A value starts here.
		w.space()
		if w.i < len(w.raw) && (w.raw[w.i] == '{' || w.raw[w.i] == '[') &&
			w.maxDepth > 0 && len(w.stack)-base >= w.maxDepth {
			return false // an array or object, even an empty one, one level too deep
		}
		switch {
		case w.next('{'):
			w.space()
			if !w.next('}') {
				w.stack = append(w.stack, '{')
				if _, ok := w.key(); !ok {
					return false
				}
				continue
			}
		case w.next('['):
			w.space()
			if !w.next(']') {
				w.stack = append(w.stack, '[')
				continue
			}
		case !w.scalar():
			return false
		}
		// A value ended: close each array or object that ends here; a ',' starts the next value.
		for len(w.stack) > base {
			w.space()
			open := w.stack[len(w.stack)-1]
			if open == '{' && w.next('}') || open == '[' && w.next(']') {
				w.stack = w.stack[:len(w.stack)-1]
				continue
			}
			if !w.next(',') {
				return false
			}
			if open == '{' {
				if _, ok := w.key(); !ok {
					return false
				}
			}
			break
		}
		if len(w.stack) == base {
			return true
		}
	}
}

// turnMCPFrom validates a turn's "mcp" member (spec WIRE-17): an object whose only member is
// "servers", an array of 1 to 32 objects with exactly the string members "id" and "url", with no
// name repeated in "mcp" or in an entry. Members are matched case-sensitively. Entries are checked
// in order, so the same member always gets the same error; no error names an id or a URL. On top
// of WIRE-17, it refuses an id Claude Code reserves (claudeReserved), which claude would skip, a
// url with a '$', which Claude Code expands from its environment (${NAME}), and a url whose host
// has a percent-encoded octet, which Claude Code decodes (mcpHostEscaped): no host escape or
// environment expansion changes the url claude requests from the one validated and journaled, and
// no variable of the node goes to a host the producer picks. Claude Code still normalizes the url
// as a WHATWG URL (an upper-case host is requested lower-case).
//
// It reads no more than it needs to refuse a member (jsonObjectHead, jsonArrayHead): it reads at
// most 2 member names of "mcp", 33 entries and 3 member names of an entry, the value of at most 1,
// 33 and 2 of them, and stops at a repeated name. Each value is a slice of raw, not a copy, and an
// id or url whose JSON text is too long for a valid one is refused before it is decoded
// (jsonString). Refusing a large member costs about what a valid one does, not a map per entry, a
// map entry per member or a copy of a long value at each level.
func turnMCPFrom(raw json.RawMessage) ([]mcpServer, error) {
	mcp, err := jsonObjectHead(raw, 1)
	switch {
	case errors.Is(err, errJSONRepeatedName):
		return nil, fmt.Errorf("%w: mcp has a repeated member", errTurnMCP)
	case err != nil || mcp == nil:
		return nil, fmt.Errorf("%w: mcp is not an object", errTurnMCP)
	}
	for name := range mcp {
		if name != "servers" {
			return nil, fmt.Errorf("%w: mcp has a member other than servers", errTurnMCP)
		}
	}
	rawServers, ok := mcp["servers"]
	if !ok {
		return nil, fmt.Errorf("%w: mcp has no servers member", errTurnMCP)
	}
	elems, err := jsonArrayHead(rawServers, maxTurnMCPServers)
	if err != nil || elems == nil {
		return nil, fmt.Errorf("%w: mcp servers is not an array of objects", errTurnMCP)
	}
	// A null entry decodes to a nil map and is refused below; any other non-object fails here.
	entries := make([]map[string]json.RawMessage, 0, len(elems))
	for _, elem := range elems {
		e, err := jsonObjectHead(elem, 2)
		switch {
		case errors.Is(err, errJSONRepeatedName):
			return nil, fmt.Errorf("%w: an mcp server has a repeated member", errTurnMCP)
		case err != nil:
			return nil, fmt.Errorf("%w: mcp servers is not an array of objects", errTurnMCP)
		}
		entries = append(entries, e)
	}
	switch {
	case len(entries) == 0:
		return nil, fmt.Errorf("%w: mcp servers is empty", errTurnMCP)
	case len(entries) > maxTurnMCPServers:
		return nil, fmt.Errorf("%w: mcp has more than %d servers", errTurnMCP, maxTurnMCPServers)
	}
	servers := make([]mcpServer, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e == nil {
			return nil, fmt.Errorf("%w: an mcp server is not an object", errTurnMCP)
		}
		for name := range e {
			if name != "id" && name != "url" {
				return nil, fmt.Errorf("%w: an mcp server has a member other than id and url", errTurnMCP)
			}
		}
		id, ok, long := jsonString(e["id"], maxTurnMCPID)
		switch {
		case !ok:
			return nil, fmt.Errorf("%w: an mcp server id is missing or not a string", errTurnMCP)
		case long:
			return nil, fmt.Errorf("%w: an mcp server id is longer than %d bytes", errTurnMCP, maxTurnMCPID)
		case !dnsLabel(id):
			return nil, fmt.Errorf("%w: an mcp server id is not a DNS-1123 label", errTurnMCP)
		case claudeReserved(id):
			return nil, fmt.Errorf("%w: an mcp server id is a name Claude Code reserves", errTurnMCP)
		case seen[id]:
			return nil, fmt.Errorf("%w: two mcp servers have the same id", errTurnMCP)
		}
		seen[id] = true
		u, ok, long := jsonString(e["url"], maxTurnMCPURL)
		switch {
		case !ok:
			return nil, fmt.Errorf("%w: an mcp server url is missing or not a string", errTurnMCP)
		case long:
			return nil, fmt.Errorf("%w: an mcp server url is longer than %d bytes", errTurnMCP, maxTurnMCPURL)
		case strings.Contains(u, "$"):
			return nil, fmt.Errorf("%w: an mcp server url has a '$', which Claude Code would expand", errTurnMCP)
		case !mcpURL(u):
			return nil, fmt.Errorf("%w: an mcp server url is not an https URL on port 443 with a host and no userinfo, query or fragment", errTurnMCP)
		case mcpHostEscaped(u):
			return nil, fmt.Errorf("%w: an mcp server url host has a percent-encoded octet, which Claude Code would decode", errTurnMCP)
		}
		servers = append(servers, mcpServer{id: id, url: u})
	}
	return servers, nil
}

// errJSONRepeatedName is jsonObjectHead's error for an object with a repeated member name.
var errJSONRepeatedName = errors.New("a JSON object member name is repeated")

// errJSONInvalid is jsonObjectHead's and jsonArrayHead's error for text that is not valid JSON or
// a value that nests deeper than maxJSONDepth.
var errJSONInvalid = errors.New("invalid JSON text or a value nested too deeply")

// jsonObjectHead reads raw, valid JSON text, as json.Unmarshal decodes it into a
// map[string]json.RawMessage: a nil map for null and an error for any value but an object or null.
// Each value is a slice of raw, not a copy, and may nest maxJSONDepth levels deep, counting
// itself, as when a json.Decoder decodes the members one by one. Unlike json.Unmarshal, it refuses
// a repeated name with errJSONRepeatedName, before reading the repeated value. It stops at the first name past limit names and returns the
// limit+1 names it read, the last one with no value: a caller that allows at most limit names,
// which it checks itself, refuses that map, and the rest of the object is not read.
func jsonObjectHead(raw []byte, limit int) (map[string]json.RawMessage, error) {
	w := jsonWalker{raw: raw, maxDepth: maxJSONDepth}
	w.space()
	switch {
	case bytes.HasPrefix(raw[w.i:], []byte("null")):
		return nil, nil
	case !w.next('{'):
		return nil, errors.New("not a JSON object")
	}
	members := make(map[string]json.RawMessage)
	w.space()
	if w.next('}') {
		return members, nil
	}
	for {
		key, ok := w.key()
		if !ok {
			return nil, errJSONInvalid
		}
		var name string
		if err := json.Unmarshal(key, &name); err != nil {
			return nil, err
		}
		if _, seen := members[name]; seen {
			return nil, errJSONRepeatedName
		}
		if len(members) == limit {
			members[name] = nil
			return members, nil
		}
		w.space()
		start := w.i
		if !w.value() {
			return nil, errJSONInvalid
		}
		members[name] = raw[start:w.i:w.i]
		w.space()
		if w.next('}') {
			return members, nil
		}
		if !w.next(',') {
			return nil, errJSONInvalid
		}
	}
}

// jsonArrayHead reads raw, valid JSON text, as json.Unmarshal decodes it into a []json.RawMessage:
// a nil slice for null and an error for any value but an array or null. Each element is a slice of
// raw, not a copy, and may nest maxJSONDepth levels deep, counting itself, as when a json.Decoder
// decodes the elements one by one. It stops at element limit+1 and returns the limit+1 elements it read:
// a caller that allows at most limit, which it checks itself, refuses them, and the rest of the
// array is not read.
func jsonArrayHead(raw []byte, limit int) ([]json.RawMessage, error) {
	w := jsonWalker{raw: raw, maxDepth: maxJSONDepth}
	w.space()
	switch {
	case bytes.HasPrefix(raw[w.i:], []byte("null")):
		return nil, nil
	case !w.next('['):
		return nil, errors.New("not a JSON array")
	}
	elems := []json.RawMessage{}
	w.space()
	if w.next(']') {
		return elems, nil
	}
	for len(elems) <= limit {
		w.space()
		start := w.i
		if !w.value() {
			return nil, errJSONInvalid
		}
		elems = append(elems, raw[start:w.i:w.i])
		w.space()
		if w.next(']') {
			return elems, nil
		}
		if !w.next(',') {
			return nil, errJSONInvalid
		}
	}
	return elems, nil
}

// jsonString decodes raw as a JSON string of at most max bytes. ok is false for a missing member,
// null or any other value. long reports a string of more than max bytes, which is not returned.
// JSON text takes at most 6 bytes (\u00XX) for each byte of the string it decodes to, so a string
// whose text is longer than 2+6*max bytes is long, and is not decoded.
func jsonString(raw json.RawMessage, max int) (s string, ok, long bool) {
	raw = bytes.TrimLeft(raw, " \t\r\n")
	switch {
	case len(raw) == 0 || raw[0] != '"':
		return "", false, false
	case len(raw)-2 > 6*max:
		return "", true, true
	case json.Unmarshal(raw, &s) != nil:
		return "", false, false
	case len(s) > max:
		return "", true, true
	}
	return s, true, false
}

// dnsLabel reports whether s is a DNS-1123 label: lowercase letters, digits and '-', starting and
// ending with a letter or digit. Claude Code turns other characters of a server name into '_',
// and two names that then match shadow each other, so no other id is passed on.
func dnsLabel(s string) bool {
	if s == "" || s[0] == '-' || s[len(s)-1] == '-' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

// mcpURL reports whether s is an https URL, in printable ASCII, with a host, on port 443 (explicit
// or default), and with no userinfo, query or fragment. That refuses a credential in userinfo or a
// query, but not one in the path (https://gateway.example/mcp/<token>), which looks like any
// other path: the url is journaled, so the producer keeps credentials out of all of it.
func mcpURL(s string) bool {
	rest, ok := strings.CutPrefix(s, "https://")
	if !ok {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] <= ' ' || s[i] >= 0x7f {
			return false
		}
	}
	if strings.ContainsAny(s, "?#") {
		return false // a query or fragment, even an empty one
	}
	authority, path, _ := strings.Cut(rest, "/")
	if !mcpAuthority(authority) {
		return false
	}
	// net/url refuses most escapes in a host, so only the path goes to it.
	_, err := url.PathUnescape(path)
	return err == nil
}

// mcpHostEscaped reports whether s, a url mcpURL accepted, has a percent-encoded octet in its
// host. Claude Code parses a url as a WHATWG URL, which decodes the host, and some escapes (%25,
// %2F, %FF: a byte a host cannot hold) give it an invalid URL. The harness refuses every escape in
// a host: one rule is simpler than telling those apart from the ones that decode to a valid host
// (https://%65xample.com is example.com).
func mcpHostEscaped(s string) bool {
	authority, _, _ := strings.Cut(strings.TrimPrefix(s, "https://"), "/")
	return strings.Contains(authority, "%")
}

// mcpAuthority reports whether a is an RFC 3986 authority with no userinfo, on port 443: a host,
// either an IPv6 literal with no zone or a reg-name, then optionally ':' and a port of digits that
// is empty or denotes 443 ("0443" included). net/url accepts more in a host ('[', ']', ':', '<'),
// which no URL holds.
func mcpAuthority(a string) bool {
	var port string
	if lit, ok := strings.CutPrefix(a, "["); ok {
		addr, after, closed := strings.Cut(lit, "]")
		ip, err := netip.ParseAddr(addr)
		if !closed || err != nil || !ip.Is6() || ip.Zone() != "" {
			return false
		}
		if after != "" {
			if port, ok = strings.CutPrefix(after, ":"); !ok {
				return false
			}
		}
	} else {
		host := a
		if i := strings.LastIndexByte(a, ':'); i >= 0 {
			host, port = a[:i], a[i+1:]
		}
		if !regName(host) {
			return false
		}
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return false
		}
	}
	return port == "" || strings.TrimLeft(port, "0") == "443"
}

// regName reports whether s is a nonempty RFC 3986 reg-name: unreserved characters, sub-delims and
// percent-encoded octets.
func regName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9',
			strings.IndexByte("-._~!$&'()*+,;=", c) >= 0:
		case c == '%' && i+2 < len(s) && isHex(s[i+1]) && isHex(s[i+2]):
			i += 2
		default:
			return false
		}
	}
	return true
}

func isHex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

// validMCPAuthToken reports whether t can follow "Bearer " in an HTTP header: nonempty, at most
// maxMCPAuthToken bytes, printable ASCII with no space. It also has no '$': Claude Code expands
// ${NAME} in a header value from its environment, so the header sent would not be t.
func validMCPAuthToken(t string) bool {
	if t == "" || len(t) > maxMCPAuthToken {
		return false
	}
	for i := 0; i < len(t); i++ {
		if t[i] <= ' ' || t[i] >= 0x7f || t[i] == '$' {
			return false
		}
	}
	return true
}

// mcpConfigDir returns the directory per-turn MCP config files are written to: the temp directory
// (TMPDIR) with its symlinks resolved, which must be a directory and must not be, or be inside, the
// work dir, work: the directory New resolved WorkDir to. The work dir is where the turn's tools
// write and Claude Code looks for project settings. Containment is checked by identity, not
// spelling: no directory on the resolved path to TMPDIR, TMPDIR itself included, may be the work
// dir (os.SameFile), so another spelling of the work dir (a different case on a case-insensitive
// file system, a bind mount of the work dir itself) is caught too. A separate mount of a directory
// inside the work dir is not: none of the directories on its path is the work dir, and telling
// would take reading the mount table.
// It returns the resolved path, the one it checked, and the directory it named then: a symlink on
// the way to TMPDIR, even one inside the work dir that a turn can retarget, does not move later
// files (openMCPDir). checkMCPDir checks again before each file is written.
func mcpConfigDir(work os.FileInfo) (string, os.FileInfo, error) {
	dir, err := filepath.Abs(os.TempDir())
	if err != nil {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory: %w", err)
	}
	realDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory: %w", err)
	}
	dirInfo, err := os.Stat(realDir)
	if err != nil {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory: %w", err)
	}
	if !dirInfo.IsDir() {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: the temp directory %q is not a directory; set TMPDIR to one", dir)
	}
	inside, err := inWorkDir(realDir, work)
	if err != nil {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory: %w", err)
	}
	if inside {
		return "", nil, fmt.Errorf("claudecode: AllowTurnMCP: the temp directory %q is inside WorkDir; set TMPDIR outside it", dir)
	}
	return realDir, dirInfo, nil
}

// inWorkDir reports whether dir, a path with no symlinks, or a directory above it is work,
// compared by identity (os.SameFile). dir has no symlinks, so each lexical parent is the directory
// it is in.
func inWorkDir(dir string, work os.FileInfo) (bool, error) {
	for d := dir; ; d = filepath.Dir(d) {
		fi, err := os.Stat(d)
		if err != nil {
			return false, err
		}
		if os.SameFile(fi, work) {
			return true, nil
		}
		if filepath.Dir(d) == d {
			return false, nil
		}
	}
}

// openMCPDir opens dir, the temp directory mcpConfigDir checked, as an os.Root, and refuses it
// unless it is still the directory mcpConfigDir found there (want), compared by identity
// (os.SameFile). The harness keeps the Root for its lifetime and creates and removes every MCP
// config file through it (writeMCPConfig, removeMCPConfig), so a file is removed from the
// directory it was written to even after that directory is renamed. os.OpenRoot opens dir for
// reading, so the harness needs read permission on it as well as write and search. Its descriptor
// is close-on-exec, so claude does not inherit it.
func openMCPDir(dir string, want os.FileInfo) (*os.Root, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory: %w", err)
	}
	fi, err := root.Stat(".")
	if err == nil && !os.SameFile(fi, want) {
		err = errors.New("another directory took its path while the harness started")
	}
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("claudecode: AllowTurnMCP: temp directory %q: %w", dir, err)
	}
	return root, nil
}

// checkMCPDir reports whether the temp directory's path New checked (h.mcpDir) still names the
// directory it opened there (h.mcpRoot, whose identity is h.mcpDirInfo), compared by identity
// (os.SameFile), and whether that directory is still outside the work dir (h.workDir), checked as
// mcpConfigDir checks it in New, after the symlinks now on that path. claude reads a turn's MCP
// config file by that path, but the harness writes it through h.mcpRoot: a turn that can write
// above the temp directory could rename it and put another directory in its place, and claude
// would then read whatever that directory holds under the file's name; or it could move the
// directory into the work dir and leave a symlink at its path, and the file would be written where
// the turn's tools write. writeMCPConfig refuses the turn instead. Like checkWorkDir, the check
// comes before the file is written and claude starts, so a directory replaced or moved between the
// two is not caught; the file is still removed (removeMCPConfig).
func (h *Harness) checkMCPDir() error {
	realDir, err := filepath.EvalSymlinks(h.mcpDir)
	var fi os.FileInfo
	if err == nil {
		fi, err = os.Stat(realDir)
	}
	if err == nil && !os.SameFile(fi, h.mcpDirInfo) {
		err = errors.New("another directory has its path")
	}
	if err != nil {
		return fmt.Errorf(
			"the temp directory was replaced or removed after the harness started: %w", err)
	}
	inside, err := inWorkDir(realDir, h.workDir)
	if err != nil {
		return fmt.Errorf("the temp directory: %w", err)
	}
	if inside {
		return errors.New("the temp directory was moved into the work dir after the harness started")
	}
	return nil
}

// checkWorkDir, with AllowTurnMCP, refuses a turn with MCP servers when the path New resolved
// WorkDir to (h.mcpWorkDir) no longer names the directory New checked the temp directory against
// (h.workDir), compared by identity (os.SameFile), or names nothing at all. Such a turn runs in
// h.mcpWorkDir, but its process resolves that path again when it starts: a turn that can write
// above the work dir could rename it and put a symlink to the temp directory in its place, and the
// next turn would run where its MCP config file is written. Only a turn with servers is checked:
// one with no "mcp" member writes no config file and runs in WorkDir as configured, as before. The
// check comes before the config file is written and claude starts, so a directory replaced between
// the two is not caught. Run calls it only for a turn with servers, which needs AllowTurnMCP, so
// New has set h.workDir.
func (h *Harness) checkWorkDir() error {
	fi, err := os.Stat(h.mcpWorkDir)
	if err == nil && os.SameFile(fi, h.workDir) {
		return nil
	}
	if err == nil {
		err = errors.New("another directory has its path")
	}
	h.logger.Warn(
		"claudecode: the work dir was replaced or removed after the harness started; refusing the turn",
		"work_dir", h.mcpWorkDir, "error", err)
	return errWorkDirReplaced
}

// mcpConfigFile is Claude Code's --mcp-config file shape.
type mcpConfigFile struct {
	MCPServers map[string]mcpConfigServer `json:"mcpServers"`
}

type mcpConfigServer struct {
	Type    string            `json:"type"` // "http": streamable HTTP
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
}

// writeMCPConfig writes the turn's servers to a new file in the temp directory, through h.mcpRoot,
// mode 0600, and returns its path under h.mcpDir. Each server gets an Authorization header with
// the placeholder token: Claude Code then sends it on every request to the server and does no
// OAuth discovery. It refuses the turn when h.mcpDir no longer names that directory, or that
// directory is now inside the work dir (checkMCPDir). The caller removes the file when the turn
// ends (removeMCPConfig); on error nothing is left behind.
func (h *Harness) writeMCPConfig(servers []mcpServer) (string, error) {
	if err := h.checkMCPDir(); err != nil {
		h.logger.Warn("claudecode: create the turn's MCP config file; refusing the turn",
			"temp_dir", h.mcpDir, "error", err)
		return "", errMCPConfigWrite
	}
	file := mcpConfigFile{MCPServers: make(map[string]mcpConfigServer, len(servers))}
	auth := map[string]string{"Authorization": "Bearer " + h.cfg.MCPAuthToken}
	for _, s := range servers {
		file.MCPServers[s.id] = mcpConfigServer{Type: "http", URL: s.url, Headers: auth}
	}
	b, err := json.Marshal(file)
	if err != nil {
		h.logger.Warn("claudecode: encode the turn's MCP config file", "error", err)
		return "", errMCPConfigWrite
	}
	f, name, err := createMCPConfig(h.mcpRoot)
	if err != nil {
		h.logger.Warn("claudecode: create the turn's MCP config file",
			"temp_dir", h.mcpDir, "error", err)
		return "", errMCPConfigWrite
	}
	path := filepath.Join(h.mcpDir, name)
	// The umask filters the creation mode: set 0600 on the open file, or a umask such as 0777
	// leaves a file claude, which runs as this user, cannot read.
	if err = f.Chmod(0o600); err == nil {
		_, err = f.Write(b)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		h.logger.Warn("claudecode: write the turn's MCP config file", "path", path, "error", err)
		h.removeMCPConfig(path)
		return "", errMCPConfigWrite
	}
	return path, nil
}

// maxMCPConfigTries bounds how many names createMCPConfig tries. Each has 64 random bits, so a
// second try is already rare.
const maxMCPConfigTries = 100

// createMCPConfig creates a new file in root named claudecode-mcp-<random>.json, opened O_EXCL with
// mode 0600 as os.CreateTemp would (os.Root has no CreateTemp), less the umask, and returns it with
// its name.
func createMCPConfig(root *os.Root) (*os.File, string, error) {
	for range maxMCPConfigTries {
		name := "claudecode-mcp-" + strconv.FormatUint(rand.Uint64(), 36) + ".json"
		f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return f, name, err
	}
	return nil, "", fmt.Errorf("no unused name after %d tries", maxMCPConfigTries)
}

// removeMCPConfig removes a turn's MCP config file, path as writeMCPConfig returned it, through
// h.mcpRoot: from the directory it was written to, even if that directory was renamed since. Claude
// Code reads it once, at startup.
func (h *Harness) removeMCPConfig(path string) {
	if err := h.mcpRoot.Remove(filepath.Base(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		h.logger.Warn("claudecode: remove the turn's MCP config file", "path", path, "error", err)
	}
}

// mcpStatus returns a server status from system/init that is safe to log: lowercase letters, '-'
// and '_', at most 32 bytes, else "unknown".
func mcpStatus(s string) string {
	if s == "" || len(s) > 32 {
		return "unknown"
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < 'a' || c > 'z') && c != '-' && c != '_' {
			return "unknown"
		}
	}
	return s
}

// logMCP logs each server the turn asked for that system/init's mcp_servers does not report as
// connected, with its status ("not_reported" when absent). Claude Code reports no reason. A server
// that failed to connect has no tools and the turn goes on. A malformed list reports no server.
func (t *turn) logMCP(raw json.RawMessage) {
	if len(t.mcp) == 0 {
		return
	}
	var reported []struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	}
	if json.Unmarshal(raw, &reported) != nil {
		reported = nil
	}
	status := make(map[string]string, len(reported))
	for _, r := range reported {
		status[r.Name] = r.Status
	}
	for _, s := range t.mcp {
		st, ok := status[s.id]
		switch {
		case st == "connected":
			continue
		case !ok:
			st = "not_reported"
		default:
			st = mcpStatus(st)
		}
		t.h.logger.Warn("claudecode: MCP server not connected",
			"session_uid", t.sessionUID, "claude_session_id", t.sessionID, "server", s.id, "status", st)
	}
}
