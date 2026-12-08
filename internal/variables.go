package internal

import "github.com/redis/go-redis/v9"

const checkEventID = `
	local eventID = ARGV[1]
	local lastEventID = redis.call('GET', KEYS[2])
	if lastEventID and eventID <= lastEventID then
		return 0
	end
`

const saveEventID = `
	redis.call('SET', KEYS[2], eventID)
	return 1
`

var SetSingleCellCountAndEventScript = redis.NewScript(checkEventID + `
	redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
` + saveEventID)

var UpdateSingleCellAndEventScript = redis.NewScript(checkEventID + `
	redis.call('HINCRBY', KEYS[1], ARGV[2], ARGV[3])
` + saveEventID)

var DelSingleCellCountAndEventScript = redis.NewScript(checkEventID + `
	redis.call('HDEL', KEYS[1], ARGV[2])
` + saveEventID)
