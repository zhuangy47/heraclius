package store

import (
	"bytes"
	"testing"
)

func TestKVStore_PutGet(t *testing.T) {
	s := New()
	s.Put([]byte("key1"), []byte("value1"))

	val, ok := s.Get([]byte("key1"))
	if !ok {
		t.Fatal("expected key to exist")
	}
	if !bytes.Equal(val, []byte("value1")) {
		t.Fatalf("expected value1, got %s", val)
	}
}

func TestKVStore_GetMissing(t *testing.T) {
	s := New()
	_, ok := s.Get([]byte("nonexistent"))
	if ok {
		t.Fatal("expected key to not exist")
	}
}

func TestKVStore_Overwrite(t *testing.T) {
	s := New()
	s.Put([]byte("key"), []byte("v1"))
	s.Put([]byte("key"), []byte("v2"))

	val, ok := s.Get([]byte("key"))
	if !ok || !bytes.Equal(val, []byte("v2")) {
		t.Fatalf("expected v2, got %s", val)
	}
}

func TestKVStore_Delete(t *testing.T) {
	s := New()
	s.Put([]byte("key"), []byte("val"))
	s.Delete([]byte("key"))

	_, ok := s.Get([]byte("key"))
	if ok {
		t.Fatal("key should be deleted")
	}
}

func TestKVStore_Size(t *testing.T) {
	s := New()
	if s.Size() != 0 {
		t.Fatal("empty store should have size 0")
	}
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("b"), []byte("2"))
	if s.Size() != 2 {
		t.Fatalf("expected size 2, got %d", s.Size())
	}
}

func TestKVStore_ValueIsolation(t *testing.T) {
	s := New()
	original := []byte("original")
	s.Put([]byte("key"), original)

	original[0] = 'X'

	val, _ := s.Get([]byte("key"))
	if val[0] == 'X' {
		t.Fatal("stored value should be a copy, not affected by external mutation")
	}

	val[0] = 'Y'
	val2, _ := s.Get([]byte("key"))
	if val2[0] == 'Y' {
		t.Fatal("returned value should be a copy")
	}
}
