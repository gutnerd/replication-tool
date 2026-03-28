package connurl

import (
	"fmt"
	"net/url"
	"strings"
)

// PostgresFromJDBC converts jdbc:postgresql://host:port/db?user=&password= to a pgx URL.
func PostgresFromJDBC(jdbc string) (string, error) {
	const prefix = "jdbc:postgresql://"
	if !strings.HasPrefix(jdbc, prefix) {
		return "", fmt.Errorf("expected URL starting with %q", prefix)
	}
	rest := strings.TrimPrefix(jdbc, prefix)
	base, q, hasQ := strings.Cut(rest, "?")
	user := ""
	pass := ""
	if hasQ {
		v, err := url.ParseQuery(q)
		if err != nil {
			return "", err
		}
		user = v.Get("user")
		pass = v.Get("password")
	}
	idx := strings.LastIndex(base, "/")
	if idx < 0 {
		return "", fmt.Errorf("missing database in path")
	}
	hostPort := base[:idx]
	dbname := base[idx+1:]
	if dbname == "" {
		return "", fmt.Errorf("empty database name")
	}
	if !strings.Contains(hostPort, ":") {
		hostPort += ":5432"
	}
	u := &url.URL{
		Scheme: "postgres",
		Path:   "/" + dbname,
	}
	if user != "" {
		u.User = url.UserPassword(user, pass)
	}
	u.Host = hostPort
	q2 := url.Values{}
	q2.Set("sslmode", "disable")
	u.RawQuery = q2.Encode()
	return u.String(), nil
}
