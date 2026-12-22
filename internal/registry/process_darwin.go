package registry

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

func process(pid int) (int, string, error) {
	infos, err := unix.SysctlKinfoProcSlice("kern.proc.pid", pid)
	if errors.Is(err, unix.ESRCH) || (err == nil && (len(infos) != 1 || int(infos[0].Proc.P_pid) != pid)) {
		return 0, "", os.ErrNotExist
	}
	if err != nil {
		return 0, "", err
	}
	info := infos[0]
	return int(info.Eproc.Ppid), darwinStart(info.Proc.P_starttime.Sec), nil
}

func darwinStart(seconds int64) string { return time.Unix(seconds, 0).UTC().Format(time.ANSIC) }

// The kernel's buffer also holds the environment, which is not parsed.
func command(pid int) (string, []string, error) {
	raw, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return "", nil, err
	}
	if len(raw) < 4 {
		return "", nil, errors.New("short process arguments")
	}
	count := int(binary.NativeEndian.Uint32(raw))
	exe, rest, ok := bytes.Cut(raw[4:], []byte{0})
	if !ok || count < 1 || count > len(rest) {
		return "", nil, errors.New("invalid process arguments")
	}
	rest = bytes.TrimLeft(rest, "\x00")
	fields := bytes.SplitN(rest, []byte{0}, count+1)
	var args []string
	for _, field := range fields[min(1, len(fields)):min(count, len(fields))] {
		args = append(args, string(field))
	}
	return string(exe), args, nil
}

func ProcessGroup(id int) ([]Key, error) {
	infos, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", id)
	if err != nil {
		return nil, err
	}
	var members []Key
	for _, p := range infos {
		if int(p.Eproc.Pgid) == id {
			members = append(members, Key{PID: int(p.Proc.P_pid), ProcStart: darwinStart(p.Proc.P_starttime.Sec)})
		}
	}
	return members, nil
}
