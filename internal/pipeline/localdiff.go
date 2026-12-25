package pipeline

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// reviewDiffBudget bounds the diff text one review pass hands a reviewer. The
// GitHub API path refuses a larger answer, and the local fallback elides file
// content rather than passing an unbounded prompt.
const reviewDiffBudget = 2 << 20

// diffResult is the diff a pass reads and where it came from. source is empty
// for the GitHub API and "local" for the checkout fallback; summarized lists
// every file whose content is not in text (a pure rename, or a block elided to
// fit reviewDiffBudget), always by path so nothing is silently dropped.
type diffResult struct {
	text       string
	source     string
	summarized []string
}

// reviewDiff reads the PR patch. GitHub answers HTTP 406 to the diff media type
// for very large PRs; only then does it build the same merge-base patch from the
// local checkout. Every other error is returned unchanged. The GitHub patch is
// bounded by boundDiff, the same as the local one.
func (s *Service) reviewDiff(ctx context.Context, r config.Repo, pr github.Pull) (diffResult, error) {
	text, e := s.GH.Diff(ctx, r.Name, pr.Number)
	if e == nil {
		text, summarized := boundDiff(text)
		return diffResult{text: text, summarized: summarized}, nil
	}
	if !isHTTPStatus(e, http.StatusNotAcceptable) {
		return diffResult{}, e
	}
	d, localErr := s.localDiff(ctx, r, pr)
	if localErr != nil {
		return diffResult{}, fmt.Errorf("%w; local diff fallback: %v", e, localErr)
	}
	return d, nil
}

func isHTTPStatus(e error, code int) bool {
	var a *github.APIError
	return errors.As(e, &a) && a.Code == code
}

// localDiff builds the PR-only patch from the configured checkout: the merge
// base of the PR base and head to the head. It fetches the same refs the review
// checkout uses, then applies the same reviewer size budget as the API path.
func (s *Service) localDiff(ctx context.Context, r config.Repo, pr github.Pull) (diffResult, error) {
	root := config.Expand(r.Root)
	if root == "" {
		return diffResult{}, errors.New("repo root is not configured")
	}
	if pr.Head.SHA == "" || pr.Base.SHA == "" {
		return diffResult{}, errors.New("PR head or base SHA is missing")
	}
	if s.Runner == nil {
		return diffResult{}, errors.New("no command runner for the local checkout")
	}
	git := func(args ...string) (string, error) {
		b, e := s.gitIn(ctx, root, args...)
		return string(b), e
	}
	field := func(args ...string) (string, error) {
		out, e := git(args...)
		return strings.TrimSpace(out), e
	}
	if _, e := field("rev-parse", "--git-dir"); e != nil {
		return diffResult{}, errors.New("repo root is not a git checkout")
	}
	// The same PR-head fetch the review checkout uses, branch fallback
	// included; an empty base ref asks for the base commit instead.
	fetch := pr
	if fetch.Base.Ref == "" {
		fetch.Base.Ref = pr.Base.SHA
	}
	if _, e := s.fetchPRHead(ctx, root, r.Name, fetch); e != nil {
		return diffResult{}, fmt.Errorf("fetch PR refs: %w", e)
	}
	have := func(sha string) bool {
		_, e := field("cat-file", "-e", sha+"^{commit}")
		return e == nil
	}
	if !have(pr.Base.SHA) {
		// A rewritten base branch can leave the PR's recorded base commit out of
		// the branch fetch; ask for that object directly as a last resort.
		if _, e := field("fetch", "--no-tags", "origin", pr.Base.SHA); e != nil || !have(pr.Base.SHA) {
			return diffResult{}, fmt.Errorf("base commit %s is not in the local checkout", pr.Base.SHA)
		}
	}
	if !have(pr.Head.SHA) {
		return diffResult{}, fmt.Errorf("head commit %s is not in the local checkout", pr.Head.SHA)
	}
	mergeBase, e := field("merge-base", pr.Base.SHA, pr.Head.SHA)
	if e != nil || mergeBase == "" {
		return diffResult{}, errors.New("base and head have no merge base in the local checkout")
	}
	text, e := git("diff", "--no-color", "--no-ext-diff", "--no-textconv", "--find-renames", mergeBase+"..."+pr.Head.SHA)
	if e != nil {
		return diffResult{}, fmt.Errorf("build local diff: %w", e)
	}
	text, summarized := summarizeLocalDiff(text, reviewDiffBudget)
	if strings.TrimSpace(text) == "" {
		return diffResult{}, errors.New("local diff is empty")
	}
	return diffResult{text: text, source: "local", summarized: summarized}, nil
}

// baseChangesDropped checks each first-parent merge's own result. A base commit
// counts when a merge lost a line text it added. A path whose entry (mode and
// blob id) at the merge is the second parent's is kept: the merge has the base's
// file as it is and lost nothing there, so under the text rule and the
// whole-file rule alike it is not blamed, counts no lines and adds no
// candidate. Everything below is about the other paths.
//
// Blame at the second parent
// says which lines each commit owns; presence is then measured by text only,
// once per file: the merge's tree must hold, for each such text, as many copies
// more than the merge's first parent holds as all introduced base commits added
// together, net of the copies they removed (a moved line adds one and removes
// one, so only the net change can be required). The first parent's copy is read
// under its own path, following a merge rename; when the first parent's file
// cannot be paired at all, presence falls back to blame at the merge for that
// path. Otherwise blame at the merge does not decide presence, so text a merge
// kept but blame reattributed is not lost (hk 7904); only after that check is a
// missing copy attributed to a commit. A lost base text is a drop unless the PR
// head carries it verbatim, count-aware per path, looked up under the path the
// file has at head (following the merge's rename and any rename up to head). A
// base text the
// merge itself dropped in a resolution is a drop; an intentional edit to a line
// the merge kept belongs in a regular commit after the merge, which the
// per-merge check does not attribute (hk 7021, hk 7032). A lost text the
// current base no longer carries is not a drop: the base rewrote or deleted it
// on its own, so the PR did not lose it (hk 7636). All of the above is the text
// rule. A path git calls binary in the base's net change since the fork point is
// never blamed and counts no lines: wholeFileDropped judges it by mode and blob
// id. A path with no net change that an introduced commit marks binary has
// nothing to lose (hk 10407). Git reads the attributes behind that verdict from
// a commit, never from the checked-out tree: the second parent for the net
// change, the commit itself for its own diff. The verdict is cached for an
// unchanged base/head pair.
func (s *Service) baseChangesDropped(ctx context.Context, r config.Repo, pr github.Pull) ([]string, error) {
	root := config.Expand(r.Root)
	if root == "" || s.Runner == nil || pr.Head.SHA == "" || pr.Base.SHA == "" {
		return nil, errors.New("base-drop check lacks checkout, runner, or PR commits")
	}
	unlock := lockPath(fmt.Sprintf("base-drop:%p", s))
	defer unlock()
	inputKey := baseDropCacheKey("pair", pr.Base.SHA, pr.Head.SHA)
	if cached, ok := s.baseDrops[inputKey]; ok {
		return slices.Clone(cached.commits), nil
	}
	git := func(args ...string) (string, error) {
		b, err := s.gitIn(ctx, root, args...)
		return string(b), err
	}
	field := func(args ...string) (string, error) {
		out, err := git(args...)
		return strings.TrimSpace(out), err
	}
	if _, err := field("rev-parse", "--git-dir"); err != nil {
		return nil, fmt.Errorf("repo root is not a git checkout: %w", err)
	}
	shallow, err := field("rev-parse", "--is-shallow-repository")
	if err != nil {
		return nil, fmt.Errorf("check shallow repository: %w", err)
	}
	if shallow == "true" {
		return nil, &baseDropUnverified{cause: "shallow", err: errors.New("base-drop check requires complete commit history; checkout is shallow")}
	}
	fetch := pr
	if fetch.Base.Ref == "" {
		fetch.Base.Ref = pr.Base.SHA
	}
	if _, err := s.fetchPRHead(ctx, root, r.Name, fetch); err != nil {
		return nil, &baseDropUnverified{cause: "fetch", err: fmt.Errorf("fetch PR refs: %w", err)}
	}
	have := func(sha string) bool {
		_, err := field("cat-file", "-e", sha+"^{commit}")
		return err == nil
	}
	if !have(pr.Base.SHA) {
		if _, err := field("fetch", "--no-tags", "origin", pr.Base.SHA); err != nil || !have(pr.Base.SHA) {
			return nil, fmt.Errorf("base commit %s is not in the local checkout", pr.Base.SHA)
		}
	}
	if !have(pr.Head.SHA) {
		return nil, fmt.Errorf("head commit %s is not in the local checkout", pr.Head.SHA)
	}
	mergeBase, err := field("merge-base", pr.Base.SHA, pr.Head.SHA)
	if err != nil || mergeBase == "" {
		return nil, errors.New("base and head have no merge base")
	}
	mergesText, err := field("rev-list", "--first-parent", "--merges", mergeBase+".."+pr.Head.SHA)
	if err != nil {
		return nil, fmt.Errorf("list PR merges: %w", err)
	}
	merges := nonemptyLines(mergesText)
	if len(merges) > baseDropMergeLimit {
		return nil, &baseDropUnverified{cause: "history_limit", err: fmt.Errorf("PR has more than %d first-parent merges", baseDropMergeLimit)}
	}
	affected := map[string]bool{}
	// dropCandidates are base texts a merge lost: its second parent had them
	// and its tree does not, count-aware by text. Each is settled against the
	// PR head below.
	var dropCandidates []dropCandidate
	candidateSeen := map[dropCandidateKey]bool{}
	// commitChanges holds the paths of every introduced commit read so far.
	commitChanges := map[string][]changedPath{}
	lineCount := 0
	blames := map[string][]blameLine{}
	for _, merge := range merges {
		parentsText, err := field("rev-list", "--parents", "-n", "1", merge)
		if err != nil {
			return nil, fmt.Errorf("read merge %s: %w", merge, err)
		}
		parents := strings.Fields(parentsText)
		if len(parents) != 3 {
			return nil, fmt.Errorf("merge %s does not have two parents", merge)
		}
		baseAncestor, err := field("merge-base", pr.Base.SHA, parents[2])
		if err != nil {
			return nil, fmt.Errorf("check merge %s second parent against base: %w", merge, err)
		}
		if baseAncestor != parents[2] {
			continue
		}
		renamesText, err := field("diff-tree", "--find-renames", "--no-commit-id", "--name-status", "-z", "-r", parents[2], merge)
		if err != nil {
			return nil, fmt.Errorf("read merge renames for %s: %w", merge, err)
		}
		renames := renamedPaths(renamesText)
		differs, err := differingPaths(git, parents[2], merge)
		if err != nil {
			return nil, fmt.Errorf("read what merge %s holds differently from the base: %w", merge, err)
		}
		forkPoint, err := field("merge-base", parents[1], parents[2])
		if err != nil || forkPoint == "" {
			return nil, fmt.Errorf("find fork point for merge %s", merge)
		}
		// pathsAfter follows one of this merge's paths to its name at head and at
		// the current base. Each rename map is read once per merge, and only when
		// the merge lost something.
		var headRenames, baseRenames map[string]string
		pathsAfter := func(mergePath string) (headPath, basePath string, err error) {
			if headRenames == nil {
				renamesToHead, err := git("diff-tree", "--find-renames", "--no-commit-id", "--name-status", "-z", "-r", merge, pr.Head.SHA)
				if err != nil {
					return "", "", fmt.Errorf("read renames from merge %s to head: %w", merge, err)
				}
				headRenames = renamedPaths(renamesToHead)
			}
			headPath = mergePath
			if renamed, ok := headRenames[mergePath]; ok {
				headPath = renamed
			}
			if baseRenames == nil {
				renamesToBase, err := git("diff-tree", "--find-renames", "--no-commit-id", "--name-status", "-z", "-r", merge, pr.Base.SHA)
				if err != nil {
					return "", "", fmt.Errorf("read renames from merge %s to base: %w", merge, err)
				}
				baseRenames = renamedPaths(renamesToBase)
			}
			basePath = mergePath
			if renamed, ok := baseRenames[mergePath]; ok {
				basePath = renamed
			}
			return headPath, basePath, nil
		}
		// firstName is the first parent's name for a path of the merge, or "" when
		// the merge did not rename it. The first parent may hold a file under
		// another name: the merge can rename it following either side. A rename is
		// a rename however much of the file was rewritten, so the threshold is low.
		var firstParentRenames map[string]string
		firstName := func(mergePath string) (string, error) {
			if firstParentRenames == nil {
				renamesFromFirst, err := git("diff-tree", "--find-renames=10%", "--no-commit-id", "--name-status", "-z", "-r", parents[1], merge)
				if err != nil {
					return "", fmt.Errorf("read renames from merge %s to its first parent: %w", merge, err)
				}
				firstParentRenames = map[string]string{}
				for old, renamed := range renamedPaths(renamesFromFirst) {
					firstParentRenames[renamed] = old
				}
			}
			return firstParentRenames[mergePath], nil
		}
		catchUp := &catchUpMerge{first: parents[1], second: parents[2], merge: merge, head: pr.Head.SHA, base: pr.Base.SHA, firstName: firstName, pathsAfter: pathsAfter}
		// netBinary holds git's binary verdict for each path the base changed
		// since the fork point.
		netChanges, err := readChangedPaths(git, parents[2], forkPoint, parents[2])
		if err != nil {
			return nil, fmt.Errorf("read base-branch changes for merge %s: %w", merge, err)
		}
		netBinary := map[string]bool{}
		for _, change := range netChanges {
			netBinary[change.path] = netBinary[change.path] || change.binary
		}
		// addedPaths and addedByPath gather, per file, the lines each introduced
		// base commit added. Presence at the merge is checked once per file over
		// all of them together, then a missing copy is attributed to a commit.
		var addedPaths []string
		addedByPath := map[string][]commitAdds{}
		introducedText, err := field("rev-list", parents[2], "^"+forkPoint)
		if err != nil {
			return nil, fmt.Errorf("list commits introduced by merge %s: %w", merge, err)
		}
		introduced := nonemptyLines(introducedText)
		// A commit an earlier merge already brought in does not count again.
		unread := 0
		for _, commit := range introduced {
			if _, seen := commitChanges[commit]; !seen {
				unread++
			}
		}
		if unread > baseDropCommitLimit-len(commitChanges) {
			return nil, &baseDropUnverified{cause: "history_limit", err: fmt.Errorf("base history exceeds %d commits", baseDropCommitLimit)}
		}
		// Every commit's paths are read before any path is judged: one commit's
		// binary mark settles a path with no net change. unseen is the commits no
		// earlier merge brought in; the text rule reads only those.
		var unseen []string
		markedBinary := map[string]bool{}
		for _, commit := range introduced {
			changes, seen := commitChanges[commit]
			if !seen {
				parentText, err := field("rev-list", "--parents", "-n", "1", commit)
				if err != nil {
					return nil, fmt.Errorf("read base commit %s: %w", commit, err)
				}
				commitParents := strings.Fields(parentText)
				revisions := []string{"--root", commit}
				if len(commitParents) > 1 {
					revisions = []string{commitParents[1], commit}
				}
				changes, err = readChangedPaths(git, commit, revisions...)
				if err != nil {
					return nil, fmt.Errorf("read changed paths for %s: %w", commit, err)
				}
				commitChanges[commit] = changes
				unseen = append(unseen, commit)
			}
			for _, change := range changes {
				if change.binary {
					markedBinary[change.path] = true
				}
			}
		}
		// binaryPaths are judged per merge, each with the newest commit that
		// changed it. Newest is by ancestry: commit dates, which order the list
		// above, can be skewed.
		var binaryPaths []string
		newestCommit := map[string]string{}
		if slices.ContainsFunc(netChanges, func(change changedPath) bool { return change.binary }) {
			ancestryText, err := field("rev-list", "--topo-order", parents[2], "^"+forkPoint)
			if err != nil {
				return nil, fmt.Errorf("order commits introduced by merge %s: %w", merge, err)
			}
			for _, commit := range nonemptyLines(ancestryText) {
				for _, change := range commitChanges[commit] {
					if netBinary[change.path] && newestCommit[change.path] == "" {
						newestCommit[change.path] = commit
						binaryPaths = append(binaryPaths, change.path)
					}
				}
			}
		}
		for _, path := range binaryPaths {
			if !differs[path] {
				continue
			}
			mergePath := path
			if renamed, ok := renames[path]; ok {
				mergePath = renamed
			}
			dropped, err := wholeFileDropped(git, catchUp, path, mergePath)
			if err != nil {
				return nil, fmt.Errorf("check binary file %s at merge %s: %w", path, merge, err)
			}
			if dropped {
				affected[newestCommit[path]] = true
			}
		}
		for _, commit := range unseen {
			for _, change := range commitChanges[commit] {
				path := change.path
				binary, changed := netBinary[path]
				if !differs[path] || binary || (!changed && markedBinary[path]) {
					continue
				}
				secondParentLines, err := fileBlame(git, parents[2], path, blames)
				if err != nil {
					return nil, fmt.Errorf("read second-parent line origins for %s: %w", path, err)
				}
				// baseTexts counts, by text, the lines the base commit owns at
				// the second parent. Presence at the merge is measured against
				// these texts, not against blame there (hk 7904).
				baseTexts := map[string]int{}
				atSecondParent := 0
				for _, line := range secondParentLines {
					if line.origin == commit {
						baseTexts[line.text]++
						atSecondParent++
					}
				}
				lineCount += atSecondParent
				if lineCount > baseDropLineLimit {
					return nil, &baseDropUnverified{cause: "history_limit", err: fmt.Errorf("base history exceeds %d added lines", baseDropLineLimit)}
				}
				if atSecondParent == 0 {
					continue
				}
				if _, ok := addedByPath[path]; !ok {
					addedPaths = append(addedPaths, path)
				}
				addedByPath[path] = append(addedByPath[path], commitAdds{commit: commit, counts: baseTexts})
			}
		}
		// Presence is one check per file over every introduced base commit: the
		// merge must hold as many copies of a text more than its first parent
		// holds as all of them added together, net of the copies they removed.
		// A per-commit check would miss a lost copy when two commits added the
		// same text and the merge kept the other one (hk 7904). Only after that
		// check is a missing copy attributed to the commits that added it.
		var forkRenames map[string]string
		for _, path := range addedPaths {
			adds := addedByPath[path]
			need := map[string]int{}
			for _, add := range adds {
				for text, n := range add.counts {
					need[text] += n
				}
			}
			mergePath := path
			if renamed, ok := renames[path]; ok {
				mergePath = renamed
			}
			mergeLines, err := fileBlame(git, merge, mergePath, blames)
			if err != nil {
				return nil, fmt.Errorf("read merge line texts for %s: %w", mergePath, err)
			}
			mergeTexts := countTexts(mergeLines)
			// candidate records one commit's lost texts for this file. The head
			// and current-base paths are read once per merge, on first use.
			candidate := func(commit string, lost []string) error {
				slices.Sort(lost)
				headPath, basePath, err := pathsAfter(mergePath)
				if err != nil {
					return err
				}
				key := dropCandidateKey{commit: commit, base: parents[2], path: path, headPath: headPath, basePath: basePath}
				if !candidateSeen[key] {
					candidateSeen[key] = true
					dropCandidates = append(dropCandidates, dropCandidate{
						dropCandidateKey: key,
						lost:             slices.Clone(lost),
					})
				}
				return nil
			}
			firstParentPath := mergePath
			renamedFromFirst := false
			renamed, err := firstName(mergePath)
			if err != nil {
				return nil, err
			}
			if renamed != "" {
				firstParentPath = renamed
				renamedFromFirst = true
			}
			present := renamedFromFirst
			if !present {
				present, err = pathPresent(git, parents[1], mergePath)
				if err != nil {
					return nil, err
				}
			}
			if !present {
				// The first parent has no file here, even though a rename may
				// have moved it out of reach of rename detection. The counts
				// cannot tell the sides apart, so presence falls back to blame
				// at the merge for this path.
				blamed := map[string]map[string]int{}
				for _, line := range mergeLines {
					if blamed[line.origin] == nil {
						blamed[line.origin] = map[string]int{}
					}
					blamed[line.origin][line.text]++
				}
				for _, add := range adds {
					var lost []string
					for text, n := range add.counts {
						if blamed[add.commit][text] < n {
							lost = append(lost, text)
						}
					}
					if len(lost) == 0 {
						continue
					}
					if err := candidate(add.commit, lost); err != nil {
						return nil, err
					}
				}
				continue
			}
			firstParentTexts, err := lineTextCounts(git, parents[1], firstParentPath, blames)
			if err != nil {
				return nil, fmt.Errorf("read first-parent line texts for %s: %w", firstParentPath, err)
			}
			// The base's added copies are net of the copies it removed: a
			// commit that moves a line adds one and removes one, and the file's
			// count does not grow, so only the net change can be required
			// (hk 7904). Blame at the merge is not consulted here: a text the
			// merge kept is not lost even when blame reattributed it.
			secondParentTexts, err := lineTextCounts(git, parents[2], path, blames)
			if err != nil {
				return nil, fmt.Errorf("read second-parent line texts for %s: %w", path, err)
			}
			forkPath := path
			if forkRenames == nil {
				renamesFromFork, err := git("diff-tree", "--find-renames", "--no-commit-id", "--name-status", "-z", "-r", forkPoint, parents[2])
				if err != nil {
					return nil, fmt.Errorf("read base-branch renames for merge %s: %w", merge, err)
				}
				forkRenames = map[string]string{}
				for old, renamed := range renamedPaths(renamesFromFork) {
					forkRenames[renamed] = old
				}
			}
			if renamed, ok := forkRenames[path]; ok {
				forkPath = renamed
			}
			forkTexts, err := lineTextCounts(git, forkPoint, forkPath, blames)
			if err != nil {
				return nil, fmt.Errorf("read fork-point line texts for %s: %w", forkPath, err)
			}
			deficit := map[string]int{}
			for text, n := range need {
				baseNet := max(0, secondParentTexts[text]-forkTexts[text])
				limit := min(n, baseNet)
				if have := max(0, mergeTexts[text]-firstParentTexts[text]); have < limit {
					deficit[text] = limit - have
				}
			}
			if len(deficit) == 0 {
				continue
			}
			texts := make([]string, 0, len(deficit))
			for text := range deficit {
				texts = append(texts, text)
			}
			slices.Sort(texts)
			for _, add := range adds {
				var lost []string
				for _, text := range texts {
					take := min(add.counts[text], deficit[text])
					if take == 0 {
						continue
					}
					deficit[text] -= take
					lost = append(lost, text)
				}
				if len(lost) == 0 {
					continue
				}
				if err := candidate(add.commit, lost); err != nil {
					return nil, err
				}
			}
		}
	}
	// A base text a merge lost is dropped unless the PR head carries it
	// verbatim. The check is count-aware per path: a text the head holds as
	// many times as the base side does is carried. Only the texts the merge
	// itself no longer carried are settled, so an edit in a regular commit
	// after a merge that kept every base text is never attributed (hk 7021,
	// hk 7904).
	for _, c := range dropCandidates {
		baseLines, err := fileBlame(git, c.base, c.path, blames)
		if err != nil {
			return nil, fmt.Errorf("read base-side line origins for %s: %w", c.path, err)
		}
		headLines, err := fileBlame(git, pr.Head.SHA, c.headPath, blames)
		if err != nil {
			return nil, fmt.Errorf("read head line texts for %s: %w", c.headPath, err)
		}
		// A verbatim copy at the base-side path counts too, when the path
		// still exists at head: a later commit can restore the original
		// path after a rename. Each path is counted on its own, never summed.
		var headOriginalLines []blameLine
		if c.headPath != c.path {
			headOriginalLines, err = fileBlame(git, pr.Head.SHA, c.path, blames)
			if err != nil {
				return nil, fmt.Errorf("read head line texts for %s: %w", c.path, err)
			}
		}
		baseAll, headAll, headOriginalAll := map[string]int{}, map[string]int{}, map[string]int{}
		for _, line := range baseLines {
			baseAll[line.text]++
		}
		for _, line := range headLines {
			headAll[line.text]++
		}
		for _, line := range headOriginalLines {
			headOriginalAll[line.text]++
		}
		// The current base is read only for a text that would be a drop, so a
		// base that never moved past it costs no extra blame. The PR is
		// blamed for a copy only when the current base still holds more copies
		// than the head does: a head that already carries every copy the base
		// holds lost nothing the base still has (hk 7636).
		var currentAll map[string]int
		for _, text := range c.lost {
			carried := max(headAll[text], headOriginalAll[text])
			if baseAll[text] <= carried {
				continue
			}
			if currentAll == nil {
				currentAll, err = currentBaseCounts(git, pr.Base.SHA, c, blames)
				if err != nil {
					return nil, err
				}
			}
			if currentAll[text] <= carried {
				continue
			}
			affected[c.commit] = true
			break
		}
	}
	var dropped []string
	for commit := range affected {
		dropped = append(dropped, commit)
	}
	slices.Sort(dropped)
	result := baseDropResult{commits: slices.Clone(dropped)}
	s.cacheBaseDrop(inputKey, result)
	return dropped, nil
}

type baseDropResult struct {
	commits []string
}

// baseDropUnverified is a base-drop check that could not reach a verdict. Its
// cause is a short token the gate reason carries as base_drop_unverified:<cause>.
type baseDropUnverified struct {
	cause string
	err   error
}

func (e *baseDropUnverified) Error() string { return e.err.Error() }

func (e *baseDropUnverified) Unwrap() error { return e.err }

const baseDropUnverifiedPrefix = "base_drop_unverified:"

// baseDropUnverifiedReason is the gate reason for a base-drop check that failed.
func baseDropUnverifiedReason(err error) string {
	var unverified *baseDropUnverified
	if errors.As(err, &unverified) {
		return baseDropUnverifiedPrefix + unverified.cause
	}
	return baseDropUnverifiedPrefix + "error"
}

// unverifiedBaseDrop returns the base_drop_unverified reason in reasons, or "".
func unverifiedBaseDrop(reasons []string) string {
	for _, reason := range reasons {
		if strings.HasPrefix(reason, baseDropUnverifiedPrefix) {
			return reason
		}
	}
	return ""
}

// baseDropWayOut is the way out of a base-drop cause that does not clear by
// itself on an unchanged head; ok is false for every other cause. Those may
// clear (a failed fetch does), so their notice waits reviewStallAfter. A new
// cause waits too unless it is listed here.
func baseDropWayOut(cause, branch string) (way string, ok bool) {
	switch cause {
	case "history_limit", "blame_limit":
		return "put the PR's change on a fresh branch from origin/" + branch + " as a new PR", true
	case "shallow":
		return "the checkout mergewake reads must be unshallowed", true
	}
	return "", false
}

func baseDropCacheKey(kind, base, head string) string { return kind + "\x00" + base + "\x00" + head }

func (s *Service) cacheBaseDrop(inputKey string, result baseDropResult) {
	if s.baseDrops == nil {
		s.baseDrops = make(map[string]baseDropResult)
	}
	s.baseDrops[inputKey] = result
}

const (
	baseDropMergeLimit  = 64
	baseDropCommitLimit = 1000
	baseDropLineLimit   = 100000
)

func nonemptyLines(text string) []string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func renamedPaths(status string) map[string]string {
	fields := strings.Split(status, "\x00")
	result := map[string]string{}
	for i := 0; i < len(fields); {
		kind := fields[i]
		i++
		if kind == "" {
			continue
		}
		if strings.HasPrefix(kind, "R") && i+1 < len(fields) {
			result[fields[i]] = fields[i+1]
			i += 2
		} else if i < len(fields) {
			i++
		}
	}
	return result
}

// commitAdds is one introduced base commit's contribution to a file: the line
// texts it owns at the merge's second parent, counted by text.
type commitAdds struct {
	commit string
	counts map[string]int
}

// dropCandidateKey identifies a base commit's file that a merge lost text
// from. base is the merge's second parent and path the file's path there; the
// head's copy lives at headPath, which equals path unless a rename moved the
// file. basePath is the file's path at the current base.
type dropCandidateKey struct {
	commit   string
	base     string
	path     string
	headPath string
	basePath string
}

// dropCandidate is a lost file with the base texts the merge no longer
// carries, count-aware. Only these texts are settled against the head.
type dropCandidate struct {
	dropCandidateKey
	lost []string
}

// currentBaseCounts counts the line texts the current base holds for a
// candidate's file, the way the head check counts them: at basePath, and at
// path too when a rename moved the file, taking the larger count per text.
func currentBaseCounts(git func(...string) (string, error), base string, c dropCandidate, blames map[string][]blameLine) (map[string]int, error) {
	lines, err := fileBlame(git, base, c.basePath, blames)
	if err != nil {
		return nil, fmt.Errorf("read current base line texts for %s: %w", c.basePath, err)
	}
	counts := map[string]int{}
	for _, line := range lines {
		counts[line.text]++
	}
	if c.basePath == c.path {
		return counts, nil
	}
	original, err := fileBlame(git, base, c.path, blames)
	if err != nil {
		return nil, fmt.Errorf("read current base line texts for %s: %w", c.path, err)
	}
	originalCounts := map[string]int{}
	for _, line := range original {
		originalCounts[line.text]++
	}
	for text, n := range originalCounts {
		counts[text] = max(counts[text], n)
	}
	return counts, nil
}

// countTexts counts the texts of lines, keyed by text.
func countTexts(lines []blameLine) map[string]int {
	counts := map[string]int{}
	for _, line := range lines {
		counts[line.text]++
	}
	return counts
}

// changedPath is one path of a diff and whether git calls its change binary.
type changedPath struct {
	path   string
	binary bool
}

// readChangedPaths lists the paths one diff-tree of revisions changes. Renames
// are not paired. Binary is git's own verdict, .gitattributes included: numstat
// counts such a change as "-" "-". The attributes are read from
// attributeRevision (--attr-source, git 2.41 or newer).
func readChangedPaths(git func(...string) (string, error), attributeRevision string, revisions ...string) ([]changedPath, error) {
	args := []string{"--attr-source=" + attributeRevision, "diff-tree", "--no-commit-id", "--no-ext-diff", "--no-renames", "-r", "--numstat", "-z"}
	numstat, err := git(append(args, revisions...)...)
	if err != nil {
		return nil, err
	}
	var changes []changedPath
	for _, record := range strings.Split(numstat, "\x00") {
		if record == "" {
			continue
		}
		fields := strings.SplitN(record, "\t", 3)
		if len(fields) != 3 {
			return nil, fmt.Errorf("unexpected numstat record %q", record)
		}
		changes = append(changes, changedPath{path: fields[2], binary: fields[0] == "-" && fields[1] == "-"})
	}
	return changes, nil
}

// differingPaths is the paths whose entry, mode and object id, is not the same
// in from and to: added, deleted or changed. Renames are not paired, and no
// configuration hides a submodule, so a path that is not listed is the same in
// both.
func differingPaths(git func(...string) (string, error), from, to string) (map[string]bool, error) {
	names, err := git("diff-tree", "--no-commit-id", "--no-renames", "--ignore-submodules=none", "--name-only", "-r", "-z", from, to)
	if err != nil {
		return nil, err
	}
	paths := map[string]bool{}
	for _, path := range strings.Split(names, "\x00") {
		if path != "" {
			paths[path] = true
		}
	}
	return paths, nil
}

// catchUpMerge is what the whole-file rule reads about one catch-up merge: the
// revisions, and the rename lookups it shares with the text rule.
type catchUpMerge struct {
	first, second, merge, head, base string

	firstName  func(mergePath string) (string, error)
	pathsAfter func(mergePath string) (headPath, basePath string, err error)
	// added caches addedEntries by revision.
	added map[string]map[string]bool
}

// wholeFileDropped reports whether the merge lost the second parent's copy of a
// binary file, named path there and mergePath in the merge. A copy is its mode
// and blob id. It is not a drop when the second parent has no file there; when
// the merge holds that copy, or holds neither it nor the first parent's copy
// (git or a person combined both sides); when the PR head has that copy; or
// when the current base no longer does. A failed read is an error.
func wholeFileDropped(git func(...string) (string, error), c *catchUpMerge, path, mergePath string) (bool, error) {
	want, err := blobEntry(git, c.second, path)
	if err != nil || want == "" {
		return false, err
	}
	// entries lists the files revision has at paths.
	entries := func(revision string, paths ...string) ([]string, error) {
		var found []string
		for i, p := range paths {
			if p == "" || slices.Contains(paths[:i], p) {
				continue
			}
			entry, err := blobEntry(git, revision, p)
			if err != nil {
				return nil, err
			}
			if entry != "" {
				found = append(found, entry)
			}
		}
		return found, nil
	}
	merged, err := entries(c.merge, path, mergePath)
	if err != nil || slices.Contains(merged, want) {
		return false, err
	}
	// A merge with no file there lost the base's change; so did one that kept
	// the first parent's copy.
	if len(merged) > 0 {
		firstPath, err := c.firstName(mergePath)
		if err != nil {
			return false, err
		}
		kept, err := entries(c.first, path, mergePath, firstPath)
		if err != nil {
			return false, err
		}
		if !slices.ContainsFunc(merged, func(entry string) bool { return slices.Contains(kept, entry) }) {
			return false, nil
		}
	}
	headPath, basePath, err := c.pathsAfter(mergePath)
	if err != nil {
		return false, err
	}
	// holds reports whether revision has the copy: at the path, at its renamed
	// path, or at any path where the second parent did not have it, so that an
	// identical file elsewhere is not taken for this one.
	holds := func(revision, renamed string) (bool, error) {
		found, err := entries(revision, path, renamed)
		if err != nil {
			return false, err
		}
		if slices.Contains(found, want) {
			return true, nil
		}
		added, ok := c.added[revision]
		if !ok {
			added, err = addedEntries(git, c.second, revision)
			if err != nil {
				return false, err
			}
			if c.added == nil {
				c.added = map[string]map[string]bool{}
			}
			c.added[revision] = added
		}
		return added[want], nil
	}
	if carried, err := holds(c.head, headPath); err != nil || carried {
		return false, err
	}
	return holds(c.base, basePath)
}

// addedEntries is the mode and blob id of every file revision holds at a path
// where from holds something else or nothing.
func addedEntries(git func(...string) (string, error), from, revision string) (map[string]bool, error) {
	diff, err := git("diff-tree", "--no-commit-id", "--no-renames", "--no-abbrev", "-r", "--raw", "-z", from, revision)
	if err != nil {
		return nil, fmt.Errorf("read files %s adds to %s: %w", revision, from, err)
	}
	added := map[string]bool{}
	// Each change is ":<old mode> <new mode> <old id> <new id> <status>", then
	// its path, both NUL-terminated.
	records := strings.Split(diff, "\x00")
	for i := 0; i+1 < len(records); i += 2 {
		fields := strings.Fields(records[i])
		if len(fields) != 5 {
			return nil, fmt.Errorf("unexpected raw diff record %q", records[i])
		}
		added[fields[1]+" "+fields[3]] = true
	}
	return added, nil
}

// blobEntry is the mode and blob id of the file at path in revision, or "" when
// no file is there: a directory or a submodule at the path is not a file.
func blobEntry(git func(...string) (string, error), revision, path string) (string, error) {
	tree, err := git("ls-tree", "-r", "-z", revision, "--", ":(literal)"+path)
	if err != nil {
		return "", fmt.Errorf("read %s at %s: %w", path, revision, err)
	}
	for _, record := range strings.Split(tree, "\x00") {
		meta, name, ok := strings.Cut(record, "\t")
		if !ok || name != path {
			continue
		}
		if fields := strings.Fields(meta); len(fields) == 3 && fields[1] == "blob" {
			return fields[0] + " " + fields[2], nil
		}
	}
	return "", nil
}

// pathPresent reports whether path exists as a blob at revision, the same way
// fileBlame decides a missing path: a directory at the path is not a file.
func pathPresent(git func(...string) (string, error), revision, path string) (bool, error) {
	tree, err := git("ls-tree", "-r", "--name-only", "-z", revision, "--", ":(literal)"+path)
	if err != nil {
		return false, err
	}
	return slices.Contains(strings.Split(tree, "\x00"), path), nil
}

// lineTextCounts counts the line texts of path at revision, keyed by text.
func lineTextCounts(git func(...string) (string, error), revision, path string, cache map[string][]blameLine) (map[string]int, error) {
	lines, err := fileBlame(git, revision, path, cache)
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	for _, line := range lines {
		counts[line.text]++
	}
	return counts, nil
}

// blameLine is one line of a file at a revision and the commit that last set it.
type blameLine struct {
	origin string
	text   string
}

// fileBlame returns every line of path at revision with its blame origin. A
// missing path has no lines. A runner that returns integrations.ErrOutputLimit
// reports blame_limit.
func fileBlame(git func(...string) (string, error), revision, path string, cache map[string][]blameLine) ([]blameLine, error) {
	key := revision + "\x00" + path
	if lines, ok := cache[key]; ok {
		return lines, nil
	}
	// --porcelain prints each commit's info block once: a header line, its info
	// lines, then one tab-prefixed line per file line.
	text, err := git("blame", "--root", "--porcelain", revision, "--", path)
	if err != nil {
		if errors.Is(err, integrations.ErrOutputLimit) {
			return nil, &baseDropUnverified{cause: "blame_limit", err: fmt.Errorf("base-drop blame for %s exceeds runner output limit", path)}
		}
		// A missing path has no blamed lines. Query one literal path so a
		// missing blob or other object error still fails closed. A directory
		// at the path lists only the files under it, so the path counts as
		// present only when a blob is listed under exactly that name (hk 7041).
		tree, treeErr := git("ls-tree", "-r", "--name-only", "-z", revision, "--", ":(literal)"+path)
		if treeErr != nil {
			return nil, treeErr
		}
		if !slices.Contains(strings.Split(tree, "\x00"), path) {
			cache[key] = nil
			return nil, nil
		}
		return nil, err
	}
	var lines []blameLine
	origin := ""
	for _, line := range strings.Split(text, "\n") {
		if content, ok := strings.CutPrefix(line, "\t"); ok {
			lines = append(lines, blameLine{origin: origin, text: content})
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 3 && len(fields) <= 4 && len(fields[0]) >= 40 {
			if _, err := strconv.Atoi(fields[1]); err != nil {
				continue
			}
			if _, err := strconv.Atoi(fields[2]); err != nil {
				continue
			}
			origin = strings.TrimPrefix(fields[0], "^")
		}
	}
	cache[key] = lines
	return lines, nil
}

// boundDiff applies reviewDiffBudget to a GitHub API patch. A patch within the
// budget is returned byte for byte with no summarized paths; a larger one is
// summarized exactly as the local fallback summarizes its patch, so both paths
// hand the reviewer the same bounded text.
func boundDiff(text string) (string, []string) {
	if len(text) <= reviewDiffBudget {
		return text, nil
	}
	return summarizeLocalDiff(text, reviewDiffBudget)
}

// summarizeLocalDiff applies the size bound the API path applies. Pure renames
// carry no content and are listed by path (git diff -M). When the patch is over
// budget, the largest elidable file blocks are elided first (ties: later file
// first) until the rest fits; each elided block keeps its header and a digest of
// the omitted text. The output keeps the original file order, and every
// summarized path is returned, so the pass body can name it. If the headers
// alone exceed the budget, the result is still over it and the caller refuses it.
func summarizeLocalDiff(diff string, budget int) (string, []string) {
	files := splitDiff(diff)
	if len(files) == 0 {
		return diff, nil
	}
	blocks := make([]string, len(files))
	headers := make([]string, len(files))
	stubLen := make([]int, len(files))
	total := 0
	for i, f := range files {
		blocks[i] = diffBlock(f)
		total += len(blocks[i])
		if elidable(f) {
			headers[i] = elidedHeader(f)
			stubLen[i] = len(headers[i]) + len(elidedNote) + hex.EncodedLen(sha256.Size) + 1
		}
	}
	// Elide the largest blocks first. A block whose stub would not be smaller
	// is never elided, so eliding can only shrink the output.
	var order []int
	for i, f := range files {
		if elidable(f) && stubLen[i] < len(blocks[i]) {
			order = append(order, i)
		}
	}
	slices.SortFunc(order, func(a, b int) int {
		if c := cmp.Compare(len(blocks[b]), len(blocks[a])); c != 0 {
			return c
		}
		return cmp.Compare(b, a)
	})
	elided := make([]bool, len(files))
	for _, i := range order {
		if total <= budget {
			break
		}
		elided[i] = true
		total += stubLen[i] - len(blocks[i])
	}
	var b strings.Builder
	var summarized []string
	for i, f := range files {
		if pureRename(f) {
			summarized = append(summarized, diffFilePath(f))
		}
		if !elided[i] {
			b.WriteString(blocks[i])
			continue
		}
		b.WriteString(headers[i])
		b.WriteString(elidedNote)
		fmt.Fprintf(&b, "%x\n", elidedDigest(f))
		if p := diffFilePath(f); p != "" {
			summarized = append(summarized, p)
		}
	}
	return b.String(), summarized
}

const elidedNote = "# mergewake: content summarized to fit the local diff budget; sha256 "

func pureRename(f diffFile) bool {
	if len(f.hunks) != 0 {
		return false
	}
	for _, line := range f.head {
		if strings.HasPrefix(line, "rename to ") || strings.HasPrefix(line, "copy to ") {
			return true
		}
	}
	return false
}

// elidable reports whether a file block carries content that may be replaced
// by a header: hunks, or the base85 body git emits for a binary file.
func elidable(f diffFile) bool {
	if len(f.hunks) != 0 {
		return true
	}
	for _, line := range f.head {
		if strings.HasPrefix(line, "GIT binary patch") {
			return true
		}
	}
	return false
}

// diffBlock reproduces one file block exactly, header lines then hunks.
func diffBlock(f diffFile) string {
	var b strings.Builder
	for _, line := range f.head {
		b.WriteString(line)
	}
	for _, h := range f.hunks {
		for _, line := range h.lines {
			b.WriteString(line)
		}
	}
	return b.String()
}

// elidedHeader keeps the metadata that names a file (paths, rename, mode,
// binary marker) and drops its content.
func elidedHeader(f diffFile) string {
	var b strings.Builder
	for _, line := range f.head {
		t := strings.TrimRight(line, "\r\n")
		keep := false
		for _, prefix := range []string{
			"diff --git ", "index ", "similarity index ", "rename from ", "rename to ",
			"copy from ", "copy to ", "new file mode ", "deleted file mode ",
			"old mode ", "new mode ", "Binary files ",
		} {
			keep = keep || strings.HasPrefix(t, prefix)
		}
		if !keep {
			continue
		}
		b.WriteString(line)
		if !strings.HasSuffix(line, "\n") {
			b.WriteString("\n")
		}
	}
	return b.String()
}

// elidedDigest digests the text an elided block still stands for. It keeps the
// file headers and every changed line (+, - and the "\ No newline" marker), the
// text the strict patch hash covers. It keeps where the changes sit, but not
// the context text: each run of unchanged lines is written as its length, so a
// change that moves within a hunk changes the digest, while a base merge that
// only rewrites context text or line numbers does not. The index line (blob
// ids, which a base merge moves) and hunk headers are left out.
func elidedDigest(f diffFile) [sha256.Size]byte {
	var b strings.Builder
	for _, line := range f.head {
		if strings.HasPrefix(line, "index ") {
			continue
		}
		b.WriteString(withNewline(line))
	}
	for _, h := range f.hunks {
		run := 0
		for _, line := range h.lines {
			switch {
			case strings.HasPrefix(line, "@@"):
				continue
			case line != "" && (line[0] == '+' || line[0] == '-' || line[0] == '\\'):
				if run > 0 {
					fmt.Fprintf(&b, "unchanged %d\n", run)
					run = 0
				}
				b.WriteString(withNewline(line))
			default:
				run++
			}
		}
		if run > 0 {
			fmt.Fprintf(&b, "unchanged %d\n", run)
		}
		b.WriteString("hunk end\n")
	}
	return sha256.Sum256([]byte(b.String()))
}

func withNewline(line string) string {
	if strings.HasSuffix(line, "\n") {
		return line
	}
	return line + "\n"
}

// diffFilePath is the new-side path, or the old one for a deletion, or the
// target of a rename.
func diffFilePath(f diffFile) string {
	var plus, minus string
	for _, line := range f.head {
		t := strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(t, "rename to "):
			return cleanDiffPath(strings.TrimPrefix(t, "rename to "))
		case strings.HasPrefix(t, "copy to "):
			return cleanDiffPath(strings.TrimPrefix(t, "copy to "))
		case strings.HasPrefix(t, "+++ "):
			plus = cleanDiffPath(strings.TrimPrefix(t, "+++ "))
		case strings.HasPrefix(t, "--- "):
			minus = cleanDiffPath(strings.TrimPrefix(t, "--- "))
		}
	}
	if plus != "" && plus != "/dev/null" {
		return plus
	}
	if minus != "" && minus != "/dev/null" {
		return minus
	}

	if len(f.head) > 0 {
		if old, new, ok := parseDiffGitPaths(strings.TrimRight(f.head[0], "\r\n")); ok {
			if p := cleanDiffPath(new); p != "" {
				return p
			}
			return cleanDiffPath(old)
		}
	}
	return ""
}

// parseDiffGitPaths splits a "diff --git <old> <new>" header into its two
// raw paths, honoring git's C-style quoting (core.quotePath): a path with
// control characters, quotes, backslashes or high bytes arrives
// double-quoted with C escapes, while plain spaces stay bare. ok is false
// when the header cannot be split without guessing: a bare line whose
// paths hold spaces is ambiguous, since the separator cannot be told
// apart from a space inside a path.
func parseDiffGitPaths(line string) (old, new string, ok bool) {
	rest, found := strings.CutPrefix(line, "diff --git ")
	if !found || rest == "" {
		return "", "", false
	}
	// A bare path never holds a double quote (git would have quoted it),
	// so the first quote, if any, opens a quoted token.
	if !strings.HasPrefix(rest, `"`) {
		if i := strings.IndexByte(rest, '"'); i >= 0 {
			// Bare old path, quoted new path: the first quote ends the
			// old side, the quoted token runs to the end of the line.
			first, second := rest[:i], rest[i:]
			tok, leftover, ok := cutQuoted(second)
			if !ok || strings.TrimRight(leftover, "\r\n") != "" {
				return "", "", false
			}
			if !strings.HasSuffix(first, " ") {
				return "", "", false
			}
			return strings.TrimSuffix(first, " "), tok, true
		}
		// Both sides are bare: sound only when they agree on one path,
		// i.e. rest rebuilds as a/<p> b/<p>. A path holding " b/" has
		// more than one separator and fails the rebuild instead of
		// guessing.
		sep := strings.Index(rest, " b/")
		if sep < 0 {
			return "", "", false
		}
		first, second := rest[:sep], rest[sep+1:]
		if !strings.HasPrefix(first, "a/") || !strings.HasPrefix(second, "b/") {
			return "", "", false
		}
		p := strings.TrimPrefix(second, "b/")
		if "a/"+p+" b/"+p != rest {
			return "", "", false
		}
		return "a/" + p, "b/" + p, true
	}
	tok, leftover, ok := cutQuoted(rest)
	if !ok || leftover == "" || leftover[0] != ' ' {
		return "", "", false
	}
	second := leftover[1:]
	if strings.HasPrefix(second, `"`) {
		tok2, leftover2, ok := cutQuoted(second)
		if !ok || strings.TrimRight(leftover2, "\r\n") != "" {
			return "", "", false
		}
		return tok, tok2, true
	}
	// Quoted old path, bare new path running to the end of the line.
	return tok, strings.TrimRight(second, "\r\n"), true
}

// cutQuoted splits a leading double-quoted token (git's C-style quoting,
// with \" and \\ escapes) from the rest of the line. ok is false when the
// quotes never close.
func cutQuoted(s string) (tok, rest string, ok bool) {
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return s[:i+1], s[i+1:], true
		}
	}
	return "", "", false
}

func cleanDiffPath(p string) string {
	p = strings.TrimSpace(p)
	if strings.HasPrefix(p, `"`) {
		if v, e := strconv.Unquote(p); e == nil {
			p = v
		}
	}
	for _, prefix := range []string{"a/", "b/"} {
		if strings.HasPrefix(p, prefix) {
			return strings.TrimPrefix(p, prefix)
		}
	}
	return p
}
