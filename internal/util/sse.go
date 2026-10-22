package util

import "bytes"

// SSELineEndings accepts both byte streams and executors that return individual lines.
type SSELineEndings struct {
	afterCR bool
}

// Normalize joins split CRLFs and separates consecutive data lines from line-oriented executors.
func (s *SSELineEndings) Normalize(pending, chunk []byte) []byte {
	if len(chunk) == 0 {
		return nil
	}
	if s.afterCR {
		chunk = bytes.TrimPrefix(chunk, []byte("\n"))
	}
	s.afterCR = len(chunk) > 0 && chunk[len(chunk)-1] == '\r'
	if bytes.IndexByte(chunk, '\r') >= 0 {
		chunk = bytes.ReplaceAll(chunk, []byte("\r\n"), []byte("\n"))
		chunk = bytes.ReplaceAll(chunk, []byte("\r"), []byte("\n"))
	}
	if len(pending) == 0 || pending[len(pending)-1] == '\n' {
		return chunk
	}
	data := []byte("data:")
	if bytes.HasPrefix(bytes.TrimLeft(chunk, " \t"), data) {
		line := bytes.TrimSpace(pending[bytes.LastIndexByte(pending, '\n')+1:])
		if bytes.HasPrefix(line, data) && SSEDataAllowsFieldBreak(line) {
			return append([]byte{'\n'}, chunk...)
		}
	}
	return chunk
}

// SSELineNeedsContinuation keeps a split data field or comment attached to its
// value. A JSON fragment on the next read can otherwise look like a raw event.
func SSELineNeedsContinuation(line []byte) bool {
	return len(line) > 0 && (line[0] == ':' || bytes.HasPrefix([]byte("data:"), line))
}

// SSEDataAllowsFieldBreak keeps a literal "data:" or "event:" inside a JSON string.
func SSEDataAllowsFieldBreak(payload []byte) bool {
	inString := false
	escaped := false
	for _, b := range payload {
		switch {
		case escaped:
			escaped = false
		case inString && b == '\\':
			escaped = true
		case b == '"':
			inString = !inString
		}
	}
	return !inString
}

// SSEChunkField recognizes a complete field name or the prefix of a split field.
func SSEChunkField(chunk []byte) (name string, complete, partial bool) {
	if len(chunk) == 0 {
		return "", false, false
	}
	for i, b := range chunk {
		if b == ':' || b == '\n' || b == '\r' {
			return string(chunk[:i]), true, false
		}
		letter := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
		digit := b >= '0' && b <= '9'
		if letter || digit || b == '-' || b == '_' || b == '.' {
			continue
		}
		return "", false, false
	}
	return "", false, true
}
