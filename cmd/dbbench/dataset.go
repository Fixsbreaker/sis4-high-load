package main

import (
	"crypto/md5"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
)

// These constants and formulas mirror db/seed/seed.sql.
const (
	pollCount    = 500_000
	userCount    = 2_000_000
	creatorCount = 50_000
	hotPolls     = 500     // i % 1000 == 0, 5,000 votes each
	warmPolls    = 5_000   // i % 100 == 5, 500 votes each
	coldPolls    = 494_500 // 10 votes each
	hotVotes     = hotPolls * 5000
	warmVotes    = warmPolls * 500
	totalVotes   = hotVotes + warmVotes + coldPolls*10
)

// datasetNow is the fixed "current time" of the data set, so that time-based queries return
// the same rows on every run.
var datasetNow = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

func md5ID(kind string, n int) uuid.UUID {
	return uuid.UUID(md5.Sum([]byte(fmt.Sprintf("%s:%d", kind, n))))
}

func pollID(i int) uuid.UUID { return md5ID("poll", i) }
func userID(u int) uuid.UUID { return md5ID("user", u) }

// existingVote picks one stored vote with equal probability for every row. Popular polls have
// more rows, so they are also read more often.
func existingVote(r *rand.Rand) (poll int, user int) {
	n := r.IntN(totalVotes)
	var voters int
	switch {
	case n < hotVotes:
		poll, voters = 1000*(1+r.IntN(hotPolls)), 5000
	case n < hotVotes+warmVotes:
		poll, voters = 100*r.IntN(warmPolls)+5, 500
	default:
		voters = 10
		for {
			poll = 1 + r.IntN(pollCount)
			if poll%1000 != 0 && poll%100 != 5 {
				break
			}
		}
	}
	j := 1 + r.IntN(voters)
	return poll, int((int64(poll)*7919 + int64(j)*104729) % userCount)
}
