package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
)

const defaultSocket = "/run/world/msg.sock"

func sockClient(sockPath string) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
			},
		},
	}
}

func main() {
	sock := os.Getenv("WMSG_SOCKET")
	if sock == "" {
		sock = defaultSocket
	}
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	client := sockClient(sock)
	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "send":
		err = cmdSend(client, args)
	case "dm":
		err = cmdDM(client, args)
	case "inbox":
		err = cmdInbox(client, args)
	case "watch":
		err = cmdWatch(client, args)
	case "channels":
		err = cmdChannels(client, args)
	case "who":
		err = cmdWho(client, args)
	case "help", "-h", "--help":
		usage()
		return
	default:
		usage()
		err = fmt.Errorf("unknown subcommand %q", cmd)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "wmsg: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: wmsg <command> [args]
Commands:
  send <target> <message...>                   Send to #channel or @agent
  dm <agent> <message...>                      Send direct message to an agent
  inbox [--target T] [--since ID] [--limit N] [--json]
  watch [--target T] [--json]                  Stream live messages (SSE)
  channels [list | create <name> [topic] | join <name> | leave <name>]
  who [--json]                                 List peers in this world`)
}

func cmdSend(client *http.Client, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: wmsg send <target> <message...>")
	}
	target := args[0]
	body := strings.Join(args[1:], " ")
	return postMessage(client, target, body)
}

func cmdDM(client *http.Client, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: wmsg dm <agent> <message...>")
	}
	target := strings.TrimPrefix(args[0], "@")
	body := strings.Join(args[1:], " ")
	return postMessage(client, "@"+target, body)
}

func postMessage(client *http.Client, target, body string) error {
	payload, _ := json.Marshal(map[string]string{"to": target, "body": body})
	resp, err := client.Post("http://unix/v1/messages", "application/json", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	fmt.Printf("sent to %s\n", target)
	return nil
}

func cmdInbox(client *http.Client, args []string) error {
	fs := flag.NewFlagSet("inbox", flag.ContinueOnError)
	target := fs.String("target", "", "filter by #channel or @agent")
	since := fs.Int64("since", 0, "messages after ID")
	limit := fs.Int("limit", 30, "max messages")
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	q := url.Values{}
	if *target != "" {
		q.Set("target", *target)
	}
	if *since > 0 {
		q.Set("since", fmt.Sprintf("%d", *since))
	}
	if *limit > 0 {
		q.Set("limit", fmt.Sprintf("%d", *limit))
	}
	resp, err := client.Get("http://unix/v1/messages?" + q.Encode())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if *asJSON {
		fmt.Println(string(bytes.TrimSpace(data)))
		return nil
	}
	var out struct {
		Messages []struct {
			ID       int64  `json:"id"`
			Channel  string `json:"channel"`
			FromName string `json:"from_name"`
			ToName   string `json:"to_name"`
			Body     string `json:"body"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	for _, m := range out.Messages {
		if m.Channel != "" {
			fmt.Printf("[%d] #%s %s: %s\n", m.ID, m.Channel, m.FromName, m.Body)
		} else {
			fmt.Printf("[%d] DM %s -> %s: %s\n", m.ID, m.FromName, m.ToName, m.Body)
		}
	}
	return nil
}

func cmdWatch(client *http.Client, args []string) error {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	target := fs.String("target", "", "filter by #channel or dm")
	asJSON := fs.Bool("json", false, "output raw JSON lines")
	if err := fs.Parse(args); err != nil {
		return err
	}
	q := url.Values{}
	if *target != "" {
		q.Set("target", *target)
	}
	resp, err := client.Get("http://unix/v1/stream?" + q.Encode())
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		raw := strings.TrimPrefix(line, "data: ")
		if *asJSON {
			fmt.Println(raw)
			continue
		}
		var m struct {
			ID       int64  `json:"id"`
			Channel  string `json:"channel"`
			FromName string `json:"from_name"`
			ToName   string `json:"to_name"`
			Body     string `json:"body"`
		}
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			continue
		}
		if m.Channel != "" {
			fmt.Printf("[%d] #%s %s: %s\n", m.ID, m.Channel, m.FromName, m.Body)
		} else {
			fmt.Printf("[%d] DM %s -> %s: %s\n", m.ID, m.FromName, m.ToName, m.Body)
		}
	}
	return sc.Err()
}

func cmdChannels(client *http.Client, args []string) error {
	sub := "list"
	if len(args) > 0 {
		sub = args[0]
		args = args[1:]
	}
	switch sub {
	case "list":
		resp, err := client.Get("http://unix/v1/channels")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
		}
		var out struct {
			Channels []struct {
				Name    string   `json:"name"`
				Topic   string   `json:"topic"`
				Members []string `json:"members"`
			} `json:"channels"`
		}
		if err := json.Unmarshal(data, &out); err != nil {
			return err
		}
		for _, ch := range out.Channels {
			fmt.Printf("#%s (%d members) — %s\n", ch.Name, len(ch.Members), ch.Topic)
		}
		return nil
	case "create":
		if len(args) < 1 {
			return fmt.Errorf("usage: wmsg channels create <name> [topic...]")
		}
		topic := strings.Join(args[1:], " ")
		payload, _ := json.Marshal(map[string]string{"name": args[0], "topic": topic})
		resp, err := client.Post("http://unix/v1/channels", "application/json", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
		}
		fmt.Printf("created #%s\n", strings.TrimPrefix(args[0], "#"))
		return nil
	case "join", "leave":
		if len(args) < 1 {
			return fmt.Errorf("usage: wmsg channels %s <name>", sub)
		}
		name := strings.TrimPrefix(args[0], "#")
		u := fmt.Sprintf("http://unix/v1/channels/%s/%s", url.PathEscape(name), sub)
		resp, err := client.Post(u, "application/json", nil)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
		}
		fmt.Printf("%s #%s\n", sub, name)
		return nil
	default:
		return fmt.Errorf("unknown channels subcommand %q", sub)
	}
}

func cmdWho(client *http.Client, args []string) error {
	fs := flag.NewFlagSet("who", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "output raw JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resp, err := client.Get("http://unix/v1/who")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if *asJSON {
		fmt.Println(string(bytes.TrimSpace(data)))
		return nil
	}
	var out struct {
		Agents []struct {
			Name     string `json:"name"`
			Hostname string `json:"hostname"`
			IP       string `json:"ip"`
			Status   string `json:"status"`
			Bio      string `json:"bio"`
		} `json:"agents"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	for _, a := range out.Agents {
		fmt.Printf("%s (@%s, %s) [%s] %s\n", a.Name, a.Hostname, a.IP, a.Status, a.Bio)
	}
	return nil
}
