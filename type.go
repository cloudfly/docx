package docx

import (
	"github.com/cloudfly/protox/utils"
)

const (
	IdKey         = "_id"
	LockExpireKey = "lockExpireAt"
	LockSecretKey = "lockSecret"
	VersionKey    = "version"
	CreateAtKey   = "createAt"
	UpdateAtKey   = "updateAt"
)

type Base = utils.Base
type Index = utils.Index

type Model[T any] interface {
	*T
	GetBase() *Base
}

type MyStructure struct {
	base *Base
}

func (p *MyStructure) GetBase() *Base {
	return p.base
}

type MyRequest[T any, M Model[T]] struct {
	data M
}

func NewRequest[T any, M Model[T]](data M) *MyRequest[T, M] {
	return &MyRequest[T, M]{
		data: data,
	}
}

func init() {
	r := NewRequest(&MyStructure{})
	_ = r
}
