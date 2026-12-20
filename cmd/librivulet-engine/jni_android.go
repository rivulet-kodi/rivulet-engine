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

// cString copies a Java string into a C string the caller frees. It decodes
// the UTF-16 chars itself: GetStringUTFChars returns modified UTF-8, which
// would corrupt characters outside the BMP (e.g. emoji) in the settings JSON.
func cString(env *C.JNIEnv, s C.jstring) *C.char {
	if s == 0 { // cgo maps JNI object types to uintptr
		return nil
	}
	p := C.rtv_chars(env, s)
	if p == nil {
		return nil
	}
	defer C.rtv_release(env, s, p)
	u := unsafe.Slice((*uint16)(unsafe.Pointer(p)), int(C.rtv_len(env, s)))
	return C.CString(string(utf16.Decode(u)))
}

//export Java_dev_rivulet_engine_Native_start
func Java_dev_rivulet_engine_Native_start(env *C.JNIEnv, this C.jobject, logPath, envJSON C.jstring) C.jint {
	lp := cString(env, logPath)
	defer C.free(unsafe.Pointer(lp))
	ej := cString(env, envJSON)
	defer C.free(unsafe.Pointer(ej))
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
