// SPDX-FileCopyrightText: 2026 The rivulet-engine Authors
//
// SPDX-License-Identifier: MIT

//go:build android && cgo

package main

// JNI entry points, so an Android app can load librivulet-engine.so with
// System.loadLibrary and call it without a native shim of its own. They wrap
// ServerStart, ServerStop and ServerVersion and bind to this Java/Kotlin class:
//
//	package dev.rivulet.engine
//	object Native {
//	    external fun start(logPath: String?, envJson: String?): Int // blocks until stopped
//	    external fun stop(): Int
//	    external fun version(): String
//	}

/*
#include <jni.h>
#include <stdlib.h>

static jsize rtv_len(JNIEnv *env, jstring s) { return (*env)->GetStringLength(env, s); }

static const jchar *rtv_chars(JNIEnv *env, jstring s) { return (*env)->GetStringChars(env, s, NULL); }

static void rtv_release(JNIEnv *env, jstring s, const jchar *p) { (*env)->ReleaseStringChars(env, s, p); }

static jstring rtv_string(JNIEnv *env, const char *p) { return (*env)->NewStringUTF(env, p); }
*/
import "C"

import (
	"unicode/utf16"
	"unsafe"
)

// cString copies a Java string into a C string the caller frees; a null
// jstring gives nil. It decodes the UTF-16 chars itself: GetStringUTFChars
// returns modified UTF-8, which would corrupt characters outside the BMP (e.g.
// emoji) in the settings JSON. ok is false if the JVM could not hand over the
// chars (out of memory, with an exception pending).
func cString(env *C.JNIEnv, s C.jstring) (_ *C.char, ok bool) {
	if s == 0 { // cgo maps JNI object types to uintptr
		return nil, true
	}
	p := C.rtv_chars(env, s)
	if p == nil {
		return nil, false
	}
	defer C.rtv_release(env, s, p)
	u := unsafe.Slice((*uint16)(unsafe.Pointer(p)), int(C.rtv_len(env, s)))
	return C.CString(string(utf16.Decode(u))), true
}

// Java_dev_rivulet_engine_Native_start returns ServerStart's code, or 1 (as
// for an init error) if a string argument could not be read.
//
//export Java_dev_rivulet_engine_Native_start
func Java_dev_rivulet_engine_Native_start(env *C.JNIEnv, this C.jobject, logPath, envJSON C.jstring) C.jint {
	// A string the JVM couldn't hand over must not start the server on defaults.
	lp, ok := cString(env, logPath)
	defer C.free(unsafe.Pointer(lp))
	if !ok {
		return 1
	}
	ej, ok := cString(env, envJSON)
	defer C.free(unsafe.Pointer(ej))
	if !ok {
		return 1
	}
	return C.jint(ServerStart(lp, ej))
}

//export Java_dev_rivulet_engine_Native_stop
func Java_dev_rivulet_engine_Native_stop(env *C.JNIEnv, this C.jobject) C.jint {
	return C.jint(ServerStop())
}

//export Java_dev_rivulet_engine_Native_version
func Java_dev_rivulet_engine_Native_version(env *C.JNIEnv, this C.jobject) C.jstring {
	return C.rtv_string(env, ServerVersion())
}
