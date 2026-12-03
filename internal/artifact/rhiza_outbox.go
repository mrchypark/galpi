package artifact

import (
	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/rhiza"
)

func toRhizaStatement(s events.Statement) rhiza.SQLStatement {
	return rhiza.SQLStatement{SQL: s.SQL, Args: s.Args}
}
