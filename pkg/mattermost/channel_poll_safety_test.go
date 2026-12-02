package mattermost

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetAllChannelsIncludingArchivedRejectsIncompleteSnapshots(t *testing.T) {
	for _, body := range []string{
		`null`, `[{"id":"channel","delete_at":0}`, `[{"id":"channel"}]`,
		`[{"id":"","delete_at":0}]`, `[{"id":"channel","delete_at":-1}]`,
		`[{"id":"channel","delete_at":0},{"id":"channel","delete_at":0}]`,
	} {
		t.Run(body, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v4/users/user/channels" || r.URL.Query().Get("include_deleted") != "true" {
					t.Errorf("unexpected listing URL: %s", r.URL)
				}
				fmt.Fprint(w, body)
			}))
			defer srv.Close()
			channels, err := GetAllChannelsIncludingArchived(t.Context(), srv.URL, "fixture", "user")
			if err == nil || channels != nil {
				t.Fatalf("incomplete snapshot accepted: channels=%v error=%v", channels, err)
			}
		})
	}
}
