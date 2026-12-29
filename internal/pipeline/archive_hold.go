package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/archive"
	"github.com/mgh3326/mergewake/internal/integrations"
)

type heldJob struct {
	Host string `json:"host"`
	Job  string `json:"job"`
	*archive.Hold
}

func (j heldJob) key() string { return "archive-held/" + j.Host + "/" + j.Job }

type holdNotice struct {
	heldJob
	EventID string    `json:"event_id"`
	Time    time.Time `json:"time"`
}

// A receipt is shared by both archive machines. The claim (or first event)
// must predate the notice for the receipt to cover this use of the name.
func (j heldJob) told(ctx context.Context) (bool, error) {
	body, found, err := (integrations.Handoffkeep{}).ReadDocument(ctx, j.key())
	if err != nil || !found {
		return false, err
	}
	var prior holdNotice
	if json.Unmarshal([]byte(body), &prior) != nil || prior.Time.IsZero() {
		return false, errors.New("invalid archive hold receipt")
	}
	return !j.Started.After(prior.Time), nil
}

func (s *Service) notifyArchiveHolds(ctx context.Context, holds []heldJob) []error {
	if len(holds) == 0 {
		return nil
	}
	if _, off := s.Notifier.(integrations.Noop); off || s.Notifier == nil {
		return []error{errors.New("보관 보류 알림을 보낼 notifier가 없어 담당 레인에 알리지 못했습니다")}
	}
	sort.Slice(holds, func(i, j int) bool {
		a, b := holds[i], holds[j]
		if a.Host != b.Host {
			return a.Host < b.Host
		}
		if a.Lane != b.Lane {
			return a.Lane < b.Lane
		}
		return a.Job < b.Job
	})
	var errs []error
	for len(holds) > 0 {
		first := holds[0]
		var pending []heldJob
		for len(holds) > 0 && holds[0].Host == first.Host && holds[0].Lane == first.Lane {
			j := holds[0]
			holds = holds[1:]
			told, err := j.told(ctx)
			if err != nil {
				errs = append(errs, fmt.Errorf("read %s: %w", j.key(), err))
			} else if !told {
				pending = append(pending, j)
			}
		}
		if len(pending) > 0 {
			errs = append(errs, s.sendArchiveHolds(ctx, pending)...)
		}
	}
	return errs
}

func (s *Service) sendArchiveHolds(ctx context.Context, jobs []heldJob) []error {
	first := jobs[0]
	msg := fmt.Sprintf("%s에서 다음 작업 폴더의 보관과 삭제를 보류했습니다. 폴더를 직접 삭제하거나 루트에 빈 KEEP-WHOLE 파일을 두면 전체를 복사한 뒤 삭제합니다. Git 작업 사본이 있으면 KEEP-WHOLE로 해제할 수 없습니다.", first.Host)
	var names []string
	for _, j := range jobs {
		line := fmt.Sprintf(" %s (%s)", j.Job, j.Kinds)
		if len(msg)+len(line)+64 > 2048 {
			break
		}
		msg += line
		names = append(names, j.Job)
	}
	if len(names) == 0 {
		return []error{fmt.Errorf("%s: archive hold message too long", first.key())}
	}
	if left := len(jobs) - len(names); left > 0 {
		msg += fmt.Sprintf(" 외 %d개는 다음 실행에서 알립니다.", left)
	}
	id := fmt.Sprintf("archive-held-%x", sha256.Sum256([]byte(first.Host+"\x00"+first.Lane+"\x00"+strings.Join(names, "\x00"))))
	if err := s.Notifier.Notify(ctx, integrations.Event{ID: id, Lane: first.Lane, Type: "order", Text: msg}); err != nil {
		return []error{fmt.Errorf("archive hold %s/%s: %w", first.Host, first.Lane, err)}
	}
	var errs []error
	now := s.now().UTC()
	for _, j := range jobs[:len(names)] {
		body, err := json.Marshal(holdNotice{j, id, now})
		if err == nil {
			err = (integrations.Handoffkeep{}).Record(ctx, j.key(), body)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("write %s: %w", j.key(), err))
		}
	}
	return errs
}
