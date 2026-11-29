// Command codegenprobe links the OfferWithOffset, OfferWithReservedValue,
// TryClaim, Commit, and Abort methods of both publication types for objdump.
package main

import (
	"os"

	"github.com/warrenguy/luas/aeron"
)

type publisher interface {
	OfferWithOffset(buffer []byte, offset, length int) aeron.OfferResult
	OfferWithReservedValue(
		buffer []byte,
		offset int,
		length int,
		supplier aeron.ReservedValueSupplier,
	) aeron.OfferResult
	TryClaim(length int) (termIndex, frameOffset int, result aeron.OfferResult, err error)
	Commit(termIndex, frameOffset int) error
	Abort(termIndex, frameOffset int) error
}

func main() {
	publishers := []publisher{&aeron.Publication{}, &aeron.ExclusivePublication{}}

	if len(os.Args) > len(publishers) {
		for _, p := range publishers {
			p.OfferWithOffset(nil, 0, 0)
			p.OfferWithReservedValue(nil, 0, 0, nil)
			termIndex, frameOffset, _, _ := p.TryClaim(0)
			_ = p.Commit(termIndex, frameOffset)
			_ = p.Abort(termIndex, frameOffset)
		}
	}
}
