package main

import (
	"errors"
	"flag"
	"fmt"

	"dipl/api/internal/meetings"
	"dipl/api/internal/tokens"
)

// Оператор выпускает личные пропуска через CLI; гостевые сессии доступны через HTTP.
// В stdout пишем только токен: его забирает вызывающая команда.
func issueToken(key tokens.AccessKey, args []string) error {
	var p meetings.Principal
	flags := flag.NewFlagSet("issue-token", flag.ContinueOnError)
	flags.StringVar(&p.UserID, "user", "", "user ID")
	flags.BoolVar(&p.Organizer, "organizer", false, "allow creating and managing own meetings")
	flags.StringVar(&p.MeetingID, "meeting", "", "invite participant to one meeting")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	token, err := key.Issue(p)
	if err != nil {
		return err
	}

	_, err = fmt.Println(token)
	return err
}
