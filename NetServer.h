#pragma once

class NetServer
{
	enum eLimit			{ eSendQ_Limit = 3000, ePayloadSize_Limit = 300 };
	enum eCreateSession	{ eResult_Success, eResult_Failed, eResult_Invalid_Socket };

	struct ReleaseInfo
	{
		LONG	ioCount		= 0;
		ULONG	releaseFlag	= 0;
	};

	struct Session
	{
		// ioCount 목적은 Session을 언제 반납하게 할지 정하기 위해서 필요합니다.
		LONG									ioCount;
		ULONG									releaseFlag;
		SOCKET									socket;
		CListQueueLF<CPacket*>					sendQueue;
		CStreamSQ								recvQueue;
		OVERLAPPED								sendOverLapped;
		OVERLAPPED								recvOverLapped;
		OVERLAPPED								sendPostOverLapped;
		UINT64									sessionID;
		std::vector<Packet*>					temporaryStorageOfSentPackets;
		ULONG									sendFlag;
		ULONG									sendAndStopFlag;
		bool									bCancelIoExFlag;
		IN_ADDR									connectionAddress;
	};

public:
	NetServer()				= default;
	virtual ~NetServer()	= default;

protected:
	virtual void OnClientJoin(const UINT64 sessionID, const LONG aceeptNow)		= 0;	// Accept 접속 완료 후 호출
	virtual void OnClientLeave(const UINT64 sessionID, const LONG aceeptNow)	= 0;	// Disconnect 후 호출
	virtual bool OnConnectionRequest(char* clientIP) const						= 0;	// Accept 직후 / false : 클라이언트 거부 / true : 접속 허용

	virtual void OnRecv(const UINT64 sessionID, Packet* packet)					= 0;	// 패킷 수신 완료 후
	virtual void OnSend(const UINT64 sessionID, const int sendSize)				= 0;	// 패킷 송신 완료 후

	virtual void OnWokerThreadBegin()											= 0;	// 워커스레드 GQCS 바로 하단에서 호출
	virtual void OnWokerThreadEnd()												= 0;	// 워커스레드 1루프 종료 후

	virtual void OnError(const int errorCode, char* msg)						= 0;	// 에러 발생시

	void	Disconnect(const UINT64 sessionID);
	UINT64	GetClientCount() const;
	void	SendPacket(const UINT64 sessionID, Packet* packet);
	void	SendAndStopPacket(const UINT64 sessionID, Packet* packet);
	void	FindIP(const UINT64 sessionID, char*& ipAddress) const;

	void	Start(SOCKET listenSocket, const WORD workerThreadCount, const WORD maxUserCount);
	void	Stop() const;

private:
	////////////////////////////////////////////////
	// 환경 파일 읽고, 초기 셋팅 관련
	////////////////////////////////////////////////
	void Initialize(const SOCKET listenSocket, const WORD workerThreadCount, const WORD maxUserCount);
	void InitializeThreadSetting();

	///////////////////////////////////////////////
	// 비동기 송수신 관련 함수
	///////////////////////////////////////////////
	void SendPost(Session* session);
	void RecvPost(Session* session);
	void Release(Session* session);

	//////////////////////////////////////////////
	// 스레드 관련
	//////////////////////////////////////////////
	static UINT WINAPI AcceptThread(PVOID param);
	void OnAcceptThread();

	static unsigned int WINAPI WorkerThread(PVOID param);
	void OnWorkerThread();

	//////////////////////////////////////////////
	// 접속 받는 부분
	//////////////////////////////////////////////
	LONG CreateSession(Session*& session);

	///////////////////////////////////////////
	// 해당 세션 찾기
	///////////////////////////////////////////
	bool FindSession(const UINT64 sessionID, Session*& session) const;

	//////////////////////////////////////////////
	// 패킷 처리 하는 부분
	//////////////////////////////////////////////
	void NetProc_Recv(Session* session, const DWORD transFerred);
	void NetProc_Send(Session* session, const DWORD transFerred);

private:
	Moniter				m_monitor; // 모니터용 변수

	/////////////////////////////////////////////////
	// 환경 파일 관련 변수
	/////////////////////////////////////////////////
	WORD				m_workerThreadCount;
	WORD				m_maxUser;

	/////////////////////////////////////////////////
	// 서버 구동 관련 변수
	/////////////////////////////////////////////////
	SOCKET				m_listenSocket;
	HANDLE				m_netServerIOCP;
	UINT64				m_sessionCount;
	std::vector<HANDLE>	m_multipleThreadHandles;

	/////////////////////////////////////////////////
	// 세션들 관리할 동적 배열
	/////////////////////////////////////////////////
	Session*			m_arraySession;

	////////////////////////////////////////////////////////////////////////////////////////
	// 세션들 사용하고 있는 배열과 사용중이지 않는 배열 구분하기 위해서 스택이라는 자료구조
	////////////////////////////////////////////////////////////////////////////////////////
	CListStackLF<WORD>	m_sessionIndex;
};