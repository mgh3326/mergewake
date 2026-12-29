package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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

// A receipt is shared by both archive machines. It covers this use of the
// name only when both sides recorded the same claim (or first event) time.
func (j heldJob) told(ctx context.Context) (bool, error) {
	body, found, err := (integrations.Handoffkeep{}).ReadDocument(ctx, j.key())
	if err != nil || !found {
		return false, err
	}
	var prior holdNotice
	if json.Unmarshal([]byte(body), &prior) != nil || prior.Hold == nil || prior.Time.IsZero() {
		return false, errors.New("invalid archive hold receipt")
	}
	return prior.Started.Equal(j.Started), nil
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
			} else if told {
				j.Notified = true
			} else {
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
	msg := fmt.Sprintf("%s에서 다음 작업 폴더의 보관과 삭제를 보류했습니다. 필요한 자료를 백업한 뒤 폴더를 직접 삭제하거나 루트에 빈 KEEP-WHOLE 파일을 두세요. "+
		"보류 대상 파일이 모두 복사되어야 원본을 삭제합니다. 크기 제한과 제외 규칙은 계속 적용되며 다른 제외 항목은 복사 없이 삭제됩니다. Git 작업 사본 보류는 유지됩니다.", first.Host)
	// A reused name needs a distinct event even when the lane and batch
	// are unchanged. Never include the send time: receipt retries must dedupe.
	hash := sha256.New()
	fmt.Fprintf(hash, "%s\x00%s", first.Host, first.Lane)
	count := 0
	for _, j := range jobs {
		line := fmt.Sprintf(" %s (%s)", j.Job, j.Kinds)
		if len(msg)+len(line)+64 > 2048 {
			break
		}
		msg += line
		fmt.Fprintf(hash, "\x00%s\x00%d", j.Job, j.Started.Unix())
		count++
	}
	if count == 0 {
		return []error{fmt.Errorf("%s: archive hold message too long", first.key())}
	}
	if left := len(jobs) - count; left > 0 {
		msg += fmt.Sprintf(" 외 %d개는 다음 실행에서 알립니다.", left)
	}
	id := fmt.Sprintf("archive-held-%x", hash.Sum(nil))
	if err := s.Notifier.Notify(ctx, integrations.Event{ID: id, Lane: first.Lane, Type: "order", Text: msg}); err != nil {
		return []error{fmt.Errorf("archive hold %s/%s: %w", first.Host, first.Lane, err)}
	}
	var errs []error
	now := s.now().UTC()
	for _, j := range jobs[:count] {
		body, err := json.Marshal(holdNotice{j, id, now})
		if err == nil {
			err = (integrations.Handoffkeep{}).Record(ctx, j.key(), body)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("write %s: %w", j.key(), err))
		} else {
			j.Notified = true
		}
	}
	return errs
}
