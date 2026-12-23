package backup

import (
	"strings"
	"testing"

	"github.com/Altinity/clickhouse-backup/v2/pkg/config"
)

func TestGetEmbeddedBackupS3KeylessLocation(t *testing.T) {
	const (
		endpoint = "https://bucket.s3.us-east-1.amazonaws.com/path"
		name     = "shard1-20261223052054"
		arn      = "arn:aws:iam::123456789012:role/clickhouse-backup"
	)
	cases := []struct {
		title       string
		assumeRole  string
		envRole     string
		envToken    string
		version     int
		wantContain string
		wantEmpty   bool
		wantErr     string
	}{
		{
			title:       "assume_role_arn emits extra_credentials form",
			assumeRole:  arn,
			version:     26006008,
			wantContain: "S3('" + endpoint + "/" + name + "/', extra_credentials(role_arn = '" + arn + "'))",
		},
		{
			title:      "assume_role_arn requires ClickHouse 25.9+",
			assumeRole: arn,
			version:    25008026,
			wantErr:    "25.9",
		},
		{
			title:       "assume_role_arn wins over IRSA env",
			assumeRole:  arn,
			envRole:     "arn:aws:iam::999999999999:role/other",
			envToken:    "/var/run/secrets/token",
			version:     26006008,
			wantContain: "S3('" + endpoint + "/" + name + "/', extra_credentials(role_arn = '" + arn + "'))",
		},
		{
			title:       "IRSA env without assume_role_arn emits bare keyless S3 form",
			envRole:     arn,
			envToken:    "/var/run/secrets/token",
			version:     26006008,
			wantContain: "S3('" + endpoint + "/" + name + "/')",
		},
		{
			title:       "IRSA env works on older servers (bare form needs no new parser)",
			envRole:     arn,
			envToken:    "/var/run/secrets/token",
			version:     24003001,
			wantContain: "S3('" + endpoint + "/" + name + "/')",
		},
		{
			title:     "IRSA token file without role arn is not a usable identity",
			envToken:  "/var/run/secrets/token",
			version:   26006008,
			wantEmpty: true,
		},
		{
			title:     "no credentials configured and no ambient identity",
			version:   26006008,
			wantEmpty: true,
		},
	}
	for _, c := range cases {
		t.Run(c.title, func(t *testing.T) {
			t.Setenv("AWS_ROLE_ARN", c.envRole)
			t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", c.envToken)
			b := NewBackuper(&config.Config{
				S3: config.S3Config{AssumeRoleARN: c.assumeRole},
			})
			got, err := b.getEmbeddedBackupS3KeylessLocation(endpoint, name, c.version)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("got err=%v location=%q, want error containing %q", err, got, c.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.wantEmpty {
				if got != "" {
					t.Fatalf("got %q, want empty location", got)
				}
				return
			}
			if got != c.wantContain {
				t.Fatalf("got %q, want %q", got, c.wantContain)
			}
		})
	}
}
