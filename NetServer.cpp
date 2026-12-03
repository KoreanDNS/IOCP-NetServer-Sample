#include "stdafx.h"

#include <WinSock2.h>
#include <WS2tcpip.h>
#include <process.h>
#include <vector>

#include "CListStackLF.h"
#include "CListQueueLF.h"
#include "Packet.h"
#include "StreamSQ.h"
#include "Moniter.h"
#include "SystemLog.h"
#include "NetServer.h"

#pragma comment (lib, "ws2_32.lib")

#define CREATE_SESSIONID(SESSIONID, INDEX) (((SESSIONID) << 16) | (INDEX))

void NetServer::Disconnect(const UINT64 sessionID)
{
	Session* session = nullptr;
	if (FindSession(sessionID, session))
	{
		// 여기서 ioCount를 가장 먼저 증가 시킨후, 작업이 완료되면 차감시켜주는 이유는
		// 다른 쓰레드에서 세션을 반납하려고 Release 함수에 진입을 했는지 안 했는지 알 수가 없는 상황입니다.
		// 그래서, 안전하게 Disconnect & 세션 반납을 하기 위해서 작업이 들어가기 전 ioCount를 올려주고 작업이 끝난 후 차감을 하는 방법을 선택하였습니다.

		if (1 == InterlockedIncrement(&session->ioCount))
		{
			if (0 == InterlockedDecrement(&session->ioCount))
				Release(session);

			return;
		}

		if (FALSE == session->releaseFlag)
		{
			if (sessionID == session->sessionID)
			{
				// CancelIoEx 함수를 사용하는 이유는
				// Client가 행이 걸려서 아무 응답이 없고
				// Server에서 주기적으로 Client로 패킷을 전달하게 된다면
				// TCP Buffer 공간, 송신 큐, 세션의 SendQ 공간이 가득차서 결국 접속을 끊어주도록 shutdown 함수를 호출하게 됩니다.
				// shutdown 함수 호출이 일어나면 결국 서버가 Client에 요청을 보내고 Client는 Server에게 응답을 전달해줘야 합니다.
				// 하지만, Client는 행이 걸려서 응답을 안 보내게 되고 결국 Client 연결을 끊어낼 수가 없습니다.
				// 그래서, CancelIoEx 함수를 이용하여 강제적으로 걸려있던 IO 작업을 모두 취소해서 세션 자원을 반납하게 했습니다.

				session->bCancelIoExFlag = true;
				::shutdown(session->socket, SD_BOTH);
				::CancelIoEx(reinterpret_cast<HANDLE>(session->socket), nullptr);
			}
		}

		if (0 == InterlockedDecrement(&session->ioCount))
			Release(session);
	}
}

UINT64 NetServer::GetClientCount() const
{
	return m_sessionCount;
}

void NetServer::SendPacket(const UINT64 sessionID, Packet* packet)
{
	Session* session = nullptr;
	if (FindSession(sessionID, session))
	{
		if (session->bCancelIoExFlag)
			return;

		// 여기서 ioCount를 가장 먼저 증가 시킨후, 작업이 완료되면 차감시켜주는 이유는
		// 다른 쓰레드에서 세션을 반납하려고 Release 함수에 진입을 했는지 안 했는지 알 수가 없는 상황입니다.
		// 그래서, 안전하게 전송 및 세션 반납을 하기 위해서 작업이 들어가기 전 ioCount를 올려주고 작업이 끝난 후 차감을 하는 방법을 선택하였습니다.

		if (1 == InterlockedIncrement(&session->ioCount))
		{
			if (0 == InterlockedDecrement(&session->ioCount))
				Release(session);

			return;
		}

		CListQueueLF<Packet*>& sendQ = session->sendQueue;
		if (eSendQ_Limit < sendQ.GetUseSize() + 1)
		{
			SYSTEM_LOG(SystemLog::eLogLevelFatal, "sessionID [%I64d] SendQ Size [%d]", sessionID, sendQ.GetUseSize());
			Disconnect(sessionID);
			return;
		}

		if (FALSE == session->releaseFlag)
		{
			if (sessionID == session->sessionID)
			{
				/******************************************************************************************************************************************************************
				// AddRef가 Enqueue(push) 기준으로 밑에 있냐 위에 있냐에 따라서 결과(버그)가 달라질 수 있다.
				// 1. AddRef()가 Enqueue 위에 있으면 정상적으로 동작
				// 2. AddRef()가 Enqueue 밑에 있으면 버그 발생
				// 버그 발생 이유 : (1)패킷이 Recv완료 통지가 발생하여 SendPaket에 도착하여 Enqueue에 넣었고 SendPost를 하였다.
				// 그리고 RecvPost를 하였고, Recv완료 통지랑 Send완료 통지가 올 것이고 Recv완료 통지에서 (2)패킷이 SendPaket에 도착하여 Enqueue에 내용을 넣었다.
				// 그리고 Ref를 하기전에 다른 스레드 Send 완료 통지에서 (1)패킷을 반납하고 SendPost를 해서 (2)패킷이 Enqueue에 넣은 내용을 보냈다.
				// 그리고 Send 완료 통지가 Ref를 1감소하고 반납을 하였다. 그 다음 아까전에~ 수행하였던 Recv완료 통지에서 (2)패킷이 Enqueue 다음에 Ref 1증가를 해서 다시 1이 되었다.
				// 그리고 마지막에 Ref를 차감하여 반납했지만 또 반납해서 똑같은 패킷이 2개가 되었다.
				// 똑같은 패킷이 다른 세션에서 2개 할당해서 2개가 동시에 Enqueue하거나 Dequeue하거나 하는 시점이 되거나..
				// 여러가지 문제로 인해서 크래쉬가 발생할 수도 있고, 다양한 버그가 나올 가능성이 충분히 존재한다.
				********************************************************************************************************************************************************************/
				packet->Encode();
				packet->AddRef();
				//InterlockedIncrement(&pSession->_lIOCount);
				sendQ.Enqueue(packet);
				SendPost(session);
				//PostQueuedCompletionStatus(_hIOPort, 1, (ULONG_PTR)pSession, &pSession->_SendPostOverLapped);
			}
		}

		if (0 == InterlockedDecrement(&session->ioCount))
			Release(session);
	}
}

void NetServer::SendAndStopPacket(const UINT64 sessionID, Packet* packet)
{
	Session* session = nullptr;
	if (FindSession(sessionID, session))
	{
		/******************************************************************************************************************************************************************
		// AddRef가 Enqueue 기준으로 밑에 있냐 위에 있냐에 따라서 결과(버그)가 달라질 수 있다.
		// 1. AddRef()가 Enqueue 위에 있으면 정상적으로 동작
		// 2. AddRef()가 Enqueue 밑에 있으면 버그 발생
		// 버그 발생 이유 : (1)패킷이 Recv완료 통지가 발생하여 SendPaket에 도착하여 Enqueue에 넣었고 SendPost를 하였다.
		// 그리고 RecvPost를 하였고, Recv완료 통지랑 Send완료 통지가 올 것이고 Recv완료 통지에서 (2)패킷이 SendPaket에 도착하여 Enqueue에 내용을 넣었다.
		// 그리고 Ref를 하기전에 다른 스레드 Send 완료 통지에서 (1)패킷을 반납하고 SendPost를 해서 (2)패킷이 Enqueue에 넣은 내용을 보냈다.
		// 그리고 Send 완료 통지가 Ref를 1감소하고 반납을 하였다. 그 다음 아까전에~ 수행하였던 Recv완료 통지에서 (2)패킷이 Enqueue 다음에 Ref 1증가를 해서 다시 1이 되었다.
		// 그리고 마지막에 Ref를 차감하여 반납했지만 또 반납해서 똑같은 패킷이 2개가 되었다.
		// 똑같은 패킷이 다른 세션에서 2개 할당해서 2개가 동시에 Enqueue하거나 Dequeue하거나 하는 시점이 되거나..
		// 여러가지 문제로 인해서 크래쉬가 발생할 수도 있고, 다양한 버그가 나올 가능성이 충분히 존재한다.
		********************************************************************************************************************************************************************/
		if (1 == InterlockedIncrement(&session->ioCount))
		{
			if (0 == InterlockedDecrement(&session->ioCount))
				Release(session);

			return;
		}

		CListQueueLF<Packet*>& sendQ = session->sendQueue;
		if (eSendQ_Limit < sendQ.GetUseSize() + 1)
		{
			SYSTEM_LOG(SystemLog::eLogLevelFatal, "sessionID [%I64d] SendQ Size [%d]", sessionID, sendQ.GetUseSize());
			Disconnect(sessionID);
			return;
		}

		if (FALSE == session->releaseFlag)
		{
			if (sessionID == session->sessionID)
			{
				if (FALSE == session->sendAndStopFlag)
				{
					packet->Encode();
					packet->AddRef();
					InterlockedIncrement(&session->ioCount);
					session->sendAndStopFlag = TRUE;
					packet->SetDisconnectFlag(true);
					sendQ.Enqueue(packet);
					PostQueuedCompletionStatus(m_netServerIOCP, 1, reinterpret_cast<ULONG_PTR>(session), &session->sendPostOverLapped);
				}
			}
		}

		if (0 == InterlockedDecrement(&session->ioCount))
			Release(session);
	}
}

void NetServer::FindIP(const UINT64 sessionID, char*& ipAddress) const
{
	Session* session = nullptr;
	if (FindSession(sessionID, session))
		InetNtopA(AF_INET, &session->connectionAddress, ipAddress, 16);
}

void NetServer::Initialize(const SOCKET listenSocket, const WORD workerThreadCount, const WORD maxUserCount)
{
	m_listenSocket			= listenSocket;
	m_workerThreadCount		= workerThreadCount;
	m_maxUser				= maxUserCount;
	m_sessionCount			= 0;
	m_multipleThreadHandles.resize(workerThreadCount);

	Packet::ObjectPool();
}

void NetServer::InitializeThreadSetting()
{
	//초기 셋팅
	m_arraySession = new Session[m_maxUser];

	for (int index = 0; index < m_maxUser; ++index)
		m_arraySession[index].ioCount = 0;

	for (WORD index = 0; index < m_maxUser; ++index)
		m_sessionIndex.push(index);

	// IOCP 셋팅
	m_netServerIOCP = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, NULL, 0, 0);

	// 워커스레드 생성
	int index = 0;
	for (; index < m_workerThreadCount; ++index)
		m_multipleThreadHandles[index] = reinterpret_cast<HANDLE>(::_beginthreadex(NULL, 0, WorkerThread, this, 0, NULL));

	m_multipleThreadHandles[index] = reinterpret_cast<HANDLE>(::_beginthreadex(NULL, 0, AcceptThread, this, 0, NULL));
}

void NetServer::SendPost(Session* session)
{
	//보낼 수 있는 상황이라면..
SENDPOST_INIT:
	if (session->bCancelIoExFlag)
		return;

	if (TRUE == InterlockedCompareExchange(&session->sendFlag, TRUE, FALSE))
		return;

	/************************************************************************************************************************************************
	// 보낼 데이터가 없었는데 있는 경우
	// 보낼 수 있는 상황인데 사이즈가 0인지 체크를 해서 보낼 수 없다면 안 보내야 한다.
	// 하지만 다시 사이즈를 한번 더 체크를 하는 이유는 멀티 태스킹 환경에서 다른 스레드가 즉 -> Recv완료 통지쪽에서 SendQ에 Enqueue를 하는 시점이면
	// 그 시점에 보낼 수 있는 상황이 되기 때문에 다시 보내는 역할을 해야 한다.
	// goto문 의도는 보내는 중 Flag를 다시 true로 변경하기 위해서 그리고 다른 스레드와 다시 누가 먼저 쓸지 경쟁을 해야 하므로..
	/************************************************************************************************************************************************/

	CListQueueLF<Packet*>& sendQ = session->sendQueue;
	DWORD sendQUseSize = static_cast<DWORD>(sendQ.GetUseSize());
	if (0 == sendQUseSize)
	{
		InterlockedExchange(&session->sendFlag, FALSE);
		if (0 == sendQ.GetUseSize())
			return;

		goto SENDPOST_INIT;
	}

	if (100 < sendQUseSize)
		sendQUseSize = 100;

	//보낼 데이터가 존재한다면
	Packet* packet[100];
	std::vector<Packet*>& temporaryStorageOfSentPackets = session->temporaryStorageOfSentPackets;
	temporaryStorageOfSentPackets.reserve(sendQUseSize);

	for (DWORD index = 0; index < sendQUseSize; ++index)
	{
		sendQ.Dequeue(packet[index]);
		temporaryStorageOfSentPackets.emplace_back(packet[index]);
	}

	WSABUF wsaBuf[100];
	DWORD wsaIndex = 0;
	while (wsaIndex < sendQUseSize)
	{
		wsaBuf[wsaIndex].buf = packet[wsaIndex]->GetBufferPtr();
		wsaBuf[wsaIndex].len = packet[wsaIndex]->GetPacketSize();

		++wsaIndex;
	}

	DWORD numberOfByteSend = 0;
	OVERLAPPED* sendOverLapped = &session->sendOverLapped;
	::memset(sendOverLapped, 0, sizeof(OVERLAPPED));

	InterlockedIncrement(&session->ioCount);
	if (::WSASend(session->socket, wsaBuf, wsaIndex, &numberOfByteSend, 0, sendOverLapped, NULL))
	{
		const int wsaGetLastError = WSAGetLastError();
		if (wsaGetLastError != WSA_IO_PENDING)
		{
			if (WSAENOBUFS == wsaGetLastError || WSA_NOT_ENOUGH_MEMORY == wsaGetLastError)
				SYSTEM_LOG(SystemLog::eLogLevelFatal, "SendPost");

			::shutdown(session->socket, SD_BOTH);
			if (0 == InterlockedDecrement(&session->ioCount))
				Release(session);
		}
	}

	if (session->bCancelIoExFlag)
		Disconnect(session->sessionID);
}

void NetServer::RecvPost(Session* session)
{
	if (session->bCancelIoExFlag)
		return;

	WSABUF wsaBuf[2];
	int wsaCount = 1;

	CStreamSQ* recvQueue = &session->recvQueue;
	wsaBuf[0].buf = recvQueue->GetWriteBufferPtr();
	wsaBuf[0].len = recvQueue->GetNotBrokenPutSize();

	if (wsaBuf[0].len < static_cast<ULONG>(recvQueue->GetFreeSize()))
	{
		wsaBuf[1].buf = recvQueue->GetBufferPtr();
		wsaBuf[1].len = recvQueue->GetFreeSize() - wsaBuf[0].len;
		wsaCount = 2;
	}

	DWORD flag = 0;
	OVERLAPPED* overLapped = &session->recvOverLapped;
	memset(overLapped, 0, sizeof(OVERLAPPED));

	InterlockedIncrement(&session->ioCount);
	if (::WSARecv(session->socket, wsaBuf, wsaCount, NULL, &flag, overLapped, NULL))
	{
		const int wsaGetLastError = WSAGetLastError();
		if (wsaGetLastError != WSA_IO_PENDING)
		{
			if (WSAENOBUFS == wsaGetLastError || WSA_NOT_ENOUGH_MEMORY == wsaGetLastError)
				SYSTEM_LOG(SystemLog::eLogLevelFatal, "SendPost");

			::shutdown(session->socket, SD_BOTH);
			InterlockedDecrement(&session->ioCount);
		}
	}

	if (session->bCancelIoExFlag)
		Disconnect(session->sessionID);
}

UINT WINAPI NetServer::AcceptThread(PVOID param)
{
	static_cast<NetServer*>(param)->OnAcceptThread();
	return 0;
}

void NetServer::OnAcceptThread()
{
	while (1)
	{
		Session*	session	= nullptr;
		const LONG	result	= CreateSession(session);
		if (eResult_Invalid_Socket == result)
			break;

		if (eResult_Success == result)
		{
			::CreateIoCompletionPort(reinterpret_cast<HANDLE>(session->socket), m_netServerIOCP, reinterpret_cast<ULONG_PTR>(session), 0);

			OnClientJoin(session->sessionID, m_monitor.GetAcceptNow());
			RecvPost(session);

			// OnClientJoin 함수에서 패킷을 보낼 수도 있고, 안 보낼 수도 있지만
			// 만약 보낸다면? OnWorkThread에서 Send 통지가 먼저 도착하고 ioCount 차감 결과 카운트가 0이 되어서 반납을 하게 됩니다.
			// 그래서, CreateSession 함수에서 ioCount를 먼저 1증가 시켜두고, 작업을 다 끝냈다면 차감을 해주는 방법으로 앞의 문제점을 해결해 주었습니다.
			if (0 == InterlockedDecrement(&session->ioCount))
				Release(session);
		}
	}
}

unsigned int WINAPI NetServer::WorkerThread(PVOID param)
{
	static_cast<NetServer*>(param)->OnWorkerThread();
	return 0;
}

void NetServer::OnWorkerThread()
{
	while (1)
	{
		DWORD		transFerred	= 0;
		Session*	session		= nullptr;
		OVERLAPPED*	overLapped	= nullptr;

		::GetQueuedCompletionStatus(m_netServerIOCP, &transFerred, reinterpret_cast<PULONG_PTR>(&session), &overLapped, INFINITE);

		if (0 == transFerred && nullptr == overLapped)
		{
			SYSTEM_LOG(SystemLog::eLogLevelFatal, "WorkerThread Error");
			break;
		}

		if (0 == transFerred)
		{
			::shutdown(session->socket, SD_BOTH);
		}
		else if (overLapped == &session->recvOverLapped)
		{
			NetProc_Recv(session, transFerred);
			RecvPost(session);
		}
		else if (overLapped == &session->sendOverLapped)
		{
			NetProc_Send(session, transFerred);
			/************************************************************************************************************************************************/
			// Send완료 통지쪽에 SendPost 있는 이유는 Recv완료통지쪽에서 보낼 데이터를 보내고 다시 Recv완료 통지가 오기를 기다리는데,
			// 그 시점에 Send완료 통지쪽에서 다시 보낼 수 있도록 플래그를 변경하기도 전에, Recv완료 통지가 먼저 다시 도착을 하여 보낼 데이터를 보내려고
			// 시도하지만 플래그가 보낼 수 없으므로 그 시점에 보낼 수가 없게 된다. 그러면 Send완료 통지쪽에 SendPost 호출 코드가 없으면 한텀 쉬는꼴이 되어 버린다.
			// 그래서 Send완료통지쪽에 SendPost를 넣었다.
			/************************************************************************************************************************************************/
			SendPost(session);
		}
		else if (overLapped == &session->sendPostOverLapped)
		{
			SendPost(session);
		}

		if (0 == InterlockedDecrement(&session->ioCount))
			Release(session);
	}
}

LONG NetServer::CreateSession(Session*& session)
{
	SOCKADDR_IN sockAddr;
	int sockAddrLen = sizeof(sockAddr);
	const SOCKET clientSock = ::accept(m_listenSocket, reinterpret_cast<SOCKADDR*>(&sockAddr), &sockAddrLen);

	if (INVALID_SOCKET == clientSock)
	{
		SYSTEM_LOG(SystemLog::eLogLevelFatal, "INVALID_SOCKET : %d", WSAGetLastError());
		return eResult_Invalid_Socket;
	}

	char ipAddress[16];
	InetNtopA(AF_INET, &sockAddr.sin_addr, ipAddress, 16);
	if (OnConnectionRequest(ipAddress))
	{
		WORD sessionIndex = 0;
		if (m_sessionIndex.pop(sessionIndex))
		{
			m_monitor.IncrementAccept();

			Session* tempSession	= &m_arraySession[sessionIndex];
			tempSession->socket		= clientSock;

			// 문제 1
			// ioCount를 0에서 1로 증가시키는 이유로 유저 접속을 받았다면
			// Client에게 접속이 되었다고 패킷을 전달할 수 있습니다.
			// 패킷이 전달된 후 IOCP send 완료통지가 도착해서 작업이 다 끝난 후 ioCount를 차감 결과 0이 된다면 세션을 반납하게 됩니다.
			// 그래서, 이러한 문제를 방지하기 위하여 가장 먼저 ioCount를 증가 시킨 후 작업이 다 끝났다면 마지막에 차감시켜주도록 했습니다.

			// 문제 2
			// ioCount를 releaseFlag 아래로 내려버린다면 세션 반납이 2번 일어나서 미정의 동작이 일어납니다.
			// 유저가 나가버린다면 A 쓰레드에서 ioCount가 0이 되어서 Release 함수를 호출이 일어나고
			// 이 순간, 다른 유저가 나가버린 유저에게 패킷을 전달합니다.
			// 그리고 나가버린 유저의 IOCP 통지를 받게 되어서 B 쓰레드에서 Release 함수를 호출을 합니다.
			// A 쓰레드에서 세션을 반납합니다.
			// A 쓰레드의 CreateSession 함수에서 반납한 세션 인덱스를 가져와서 Session을 초기화를 합니다.
			// 이때, releaseFlag를 ioCount보다 먼저 초기화를 해버린다면
			// B 쓰레드에서 반납을 할 수 있는 상태가 되어 버립니다.
			// 이런 일이 안 일어나도록 ioCount를 먼저 1 증가 해주고, releaseFlag를 초기화 해줘야 합니다.
#pragma TODO("구조체를 클래스로 변경하고 멤버 변수를 내재화하는 게 깔끔해 보이지 않을까?")
			UINT64 sessionID = ++m_sessionCount;
			tempSession->sessionID = CREATE_SESSIONID(sessionID, sessionIndex); //왼쪽 6바이트 세션 아이디, 오른쪽 2바이트 배열 인덱스
			InterlockedIncrement(&tempSession->ioCount);
			tempSession->sendAndStopFlag	= FALSE;
			tempSession->sendFlag			= FALSE;
			tempSession->releaseFlag		= FALSE;
			tempSession->bCancelIoExFlag	= FALSE;
			tempSession->connectionAddress	= sockAddr.sin_addr;

			session = tempSession;
			return eResult_Success;
		}

		SYSTEM_LOG(SystemLog::eLogLevelFatal, "Session is Empty");
		closesocket(clientSock);
		return eResult_Failed;
	}

	SYSTEM_LOG(SystemLog::eLogLevelFatal, "Deny Access.");
	closesocket(clientSock);
	return eResult_Failed;
}

void NetServer::Release(Session* session)
{
	ReleaseInfo ComperandRelease{0, FALSE};
	ReleaseInfo ExchangeRelease{0, TRUE};

	// session의 ioCount와 releaseFlag를 확인하여 반납할 수 있는지 확인합니다.
	// ioCount == 0, releaseFlag == FALSE이면 반납할 수 있는 상태입니다.
	// 반납할 수 있다면 최종적으로 releaseFlag를 TRUE로 변경합니다.
	if (*reinterpret_cast<LONG64*>(&ComperandRelease) != InterlockedCompareExchange64(reinterpret_cast<LONG64*>(session), *reinterpret_cast<LONG64*>(&ExchangeRelease), *reinterpret_cast<LONG64*>(&ComperandRelease)))
		return;

	const UINT64	sessionID		= session->sessionID;
	const WORD		sessionIndex	= static_cast<WORD>(sessionID);
	if (sessionIndex < m_maxUser)
	{
		OnClientLeave(sessionID, m_monitor.DecrementAcceptNow());
		::closesocket(session->socket);

		Packet* packet = nullptr;
		CListQueueLF<Packet*>& sendQ = session->sendQueue;
		while (sendQ.Dequeue(packet))
			Packet::Free(packet);

		std::vector<Packet*>& temporaryStorageOfSentPackets = session->temporaryStorageOfSentPackets;
		for (Packet* curPacket : temporaryStorageOfSentPackets)
			Packet::Free(curPacket);

		temporaryStorageOfSentPackets.clear();

		session->recvQueue.ResetReadAndWritePos();
		m_sessionIndex.push(sessionIndex);
	}
}

void NetServer::NetProc_Recv(Session* session, const DWORD transFerred)
{
	CStreamSQ& recvQueue = session->recvQueue;
	recvQueue.MoveWritePos(transFerred);
	const UINT headerLen	= Packet::GetHeaderLen();
	UINT recvUseSize		= recvQueue.GetUseSize();

	while (1)
	{
		if (recvUseSize < headerLen)
			return;

#pragma TODO("현재는 패킷 암호화 방식을 XOR 이용하지만, 추후 blowfish 암호화 변경을 고려해보자.")
		//...마샬링 과정
		//Code(1byte) - Len(2byte) - Rand XOR Code(1byte) - CheckSum(1byte)
		//하나의 패킷이 완성 되었는지 판단
		char headerInfo[3];
		recvQueue.Peek(headerInfo, 3);
		const WORD payloadSize = *reinterpret_cast<WORD*>(&headerInfo[1]);
		if (ePayloadSize_Limit <= payloadSize)
		{
			::shutdown(session->socket, SD_BOTH);
			return;
		}

		if (recvUseSize < headerLen + payloadSize)
			return;

		m_monitor.IncrementRecvPacketTPS();
		Packet* packet = Packet::Alloc();

		recvQueue.Dequeue(packet->GetBufferPtr(), headerLen + payloadSize);
		packet->MoveWritePos(payloadSize);
		if (!packet->Decode())
		{
			::shutdown(session->socket, SD_BOTH);
			Packet::Free(packet);
			return;
		}

		OnRecv(session->sessionID, packet);
		recvUseSize -= (headerLen + payloadSize);
		Packet::Free(packet);
	}
}

void NetServer::NetProc_Send(Session* session, const DWORD transFerred)
{
	UNREFERENCED_PARAMETER(transFerred);

	std::vector<Packet*>& temporaryStorageOfSentPackets	= session->temporaryStorageOfSentPackets;
	const bool bDisconnectingFlag						= temporaryStorageOfSentPackets.back()->GetDisconnectFlag(); // 마지막 패킷 정보에 접속을 끊을 지 여부를 저장하고 있습니다.
	
	for (Packet* curPacket : temporaryStorageOfSentPackets)
	{
		m_monitor.IncrementSendPacketTPS();
		Packet::Free(curPacket);
	}
	temporaryStorageOfSentPackets.clear();

	if (bDisconnectingFlag) ::shutdown(session->socket, SD_BOTH);
	else					InterlockedExchange(&session->sendFlag, FALSE);
}

bool NetServer::FindSession(const UINT64 sessionID, Session*& session) const
{
	const WORD sessionIndex = static_cast<WORD>(sessionID);
	if (sessionIndex < m_maxUser)
	{
		session = &m_arraySession[sessionIndex];
		return true;
	}

	return false;
}

void NetServer::Start(SOCKET listenSocket, const WORD workerThreadCount, const WORD maxUserCount)
{
	Initialize(listenSocket, workerThreadCount, maxUserCount);
	InitializeThreadSetting();
}

void NetServer::Stop() const
{
	if (m_listenSocket)
		::closesocket(m_listenSocket);

	int index = 0;
	for (; index < m_workerThreadCount; index++)
		::PostQueuedCompletionStatus(m_netServerIOCP, 0, NULL, nullptr);

	::WaitForMultipleObjects(m_workerThreadCount, &m_multipleThreadHandles[0], TRUE, INFINITE);

	for (const HANDLE handle : m_multipleThreadHandles)
		::CloseHandle(handle);

	::WSACleanup();
}