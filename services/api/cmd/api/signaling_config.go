package main

import (
	"errors"
	"net/url"
	"os"
	"strings"
)

func publicAPIURL() (string, error) {
	u, err := url.Parse(os.Getenv("API_PUBLIC_URL"))
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.Path != "" && u.Path != "/" || u.RawPath != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return "", errors.New("API_PUBLIC_URL must be an HTTP(S) origin without credentials, path, query or fragment")
	}
	u.Path = ""
	u.Host = strings.ToLower(u.Host)
	if u.Scheme == "http" && u.Port() == "80" || u.Scheme == "https" && u.Port() == "443" {
		u.Host = u.Hostname()
		if strings.Contains(u.Host, ":") {
			u.Host = "[" + u.Host + "]"
		}
	}
	return u.String(), nil
}
