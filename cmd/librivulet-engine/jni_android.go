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

static const char *rtv_chars(JNIEnv *env, jstring s) {
	return s == NULL ? NULL : (*env)->GetStringUTFChars(env, s, NULL);
}

static void rtv_release(JNIEnv *env, jstring s, const char *p) {
	if (p != NULL) (*env)->ReleaseStringUTFChars(env, s, p);
}

static jstring rtv_string(JNIEnv *env, const char *p) {
	return (*env)->NewStringUTF(env, p);
}
*/
import "C"

//export Java_dev_rivulet_engine_Native_start
func Java_dev_rivulet_engine_Native_start(env *C.JNIEnv, this C.jobject, logPath, envJSON C.jstring) C.jint {
	lp := C.rtv_chars(env, logPath)
	defer C.rtv_release(env, logPath, lp)
	ej := C.rtv_chars(env, envJSON)
	defer C.rtv_release(env, envJSON, ej)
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
