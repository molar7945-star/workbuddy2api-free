package upstream

import (
	"net/http/httptest"
	"testing"

	"workbuddy2api/internal/auth"
)

func TestDumpChatHeaders(t *testing.T) {
	c := &Client{}
	a := &auth.Auth{}
	a.UID = "7ba902e1-75a3-427a-aebc-61534246b0a4"
	a.AccessToken = "FAKE_TOKEN"
	a.Domain = "www.codebuddy.cn"

	req := httptest.NewRequest("POST", "https://copilot.tencent.com/console/chat/completions", nil)
	c.ChatHeaders(req, a, "", ChatMeta{ConversationRequestID: "test-req"})

	for k, v := range req.Header {
		t.Logf("%s: %v", k, v)
	}
}
