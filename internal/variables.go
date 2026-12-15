package internal

import "github.com/redis/go-redis/v9"

const checkConsumeSequence = `
	local sequence = ARGV[2]
	local lastSequence = redis.call('GET', KEYS[3])
	if lastSequence and sequence <= lastSequence then
		return redis.error_reply('consume sequence must be greater than the stored sequence')
	end
`

const saveConsumeSequence = `
	redis.call('MSET', KEYS[2], ARGV[1], KEYS[3], sequence)
	return 1
`

var SetSingleCellCountAndEventScript = redis.NewScript(checkConsumeSequence + `
	redis.call('HSET', KEYS[1], ARGV[3], 0)
` + saveConsumeSequence)

var UpdateSingleCellAndEventScript = redis.NewScript(checkConsumeSequence + `
	redis.call('HINCRBY', KEYS[1], ARGV[3], ARGV[4])
` + saveConsumeSequence)

var DelSingleCellCountAndEventScript = redis.NewScript(checkConsumeSequence + `
	redis.call('HDEL', KEYS[1], ARGV[3])
` + saveConsumeSequence)
